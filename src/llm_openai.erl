-module(llm_openai).

%% OpenAI Responses API behind the llm behaviour. openai.erl does the HTTP and
%% SSE; this module runs a relay process that turns its messages into
%% llm:event()s.

-behaviour(llm).

-export([start/2, cancel/1, parts/1]).

-spec start(llm:request(), llm:config()) -> {ok, pid()} | {error, term()}.
start(Request, Config) ->
    case api_key(Config) of
        {ok, Key} ->
            Owner = self(),
            {ok, spawn(fun() -> relay_init(Owner, Request, Key, Config) end)};
        Error ->
            Error
    end.

-spec cancel(pid()) -> ok.
cancel(Ref) ->
    Ref ! cancel,
    ok.

relay_init(Owner, Request, Key, Config) ->
    OwnerRef = erlang:monitor(process, Owner),
    Options = maps:merge(#{api_key => Key, stream => true}, maps:with([base_url], Config)),
    case openai:responses(body(Request), Options) of
        {ok, Http} ->
            relay(Owner, OwnerRef, Http);
        {error, Reason} ->
            Owner ! {llm, self(), {error, Reason}}
    end.

%% openai's request process monitors us, so returning from here cancels it.
relay(Owner, OwnerRef, Http) ->
    receive
        cancel ->
            openai:cancel(Http),
            ok;
        {'DOWN', OwnerRef, process, _, _} ->
            ok;
        {openai, Http, event, Type, Data} ->
            case event(Type, Data) of
                skip ->
                    relay(Owner, OwnerRef, Http);
                {continue, Event} ->
                    Owner ! {llm, self(), Event},
                    relay(Owner, OwnerRef, Http);
                {stop, Event} ->
                    Owner ! {llm, self(), Event},
                    ok
            end;
        {openai, Http, error, Reason} ->
            Owner ! {llm, self(), {error, {request_error, Reason}}},
            ok;
        %% The stream closed without a completed, failed or incomplete event.
        {openai, Http, stream_end, _Headers} ->
            Owner ! {llm, self(), {error, stream_ended}},
            ok;
        _ ->
            relay(Owner, OwnerRef, Http)
    end.

event({response, output_text, delta}, #{<<"delta">> := Text}) when is_binary(Text) ->
    {continue, {text_delta, Text}};
event({response, output_item, added}, {function_call, CallId, Name, _}) ->
    {continue, {tool_call_started, CallId, Name}};
event({response, output_item, done}, {function_call, CallId, Name, Args}) ->
    {continue, {tool_call, CallId, Name, Args}};
event({response, completed}, #{<<"response">> := Response}) ->
    {stop, {done, parts(Response)}};
event({response, failed}, Data) ->
    {stop, {error, {response_failed, Data}}};
event({response, incomplete}, Data) ->
    {stop, {error, {response_incomplete, Data}}};
event(_, _) ->
    skip.

%% A completed response's output items as parts, oldest first. Also used to
%% read conversations stored before the llm behaviour, which hold the raw
%% response.
-spec parts(map()) -> [llm:part()].
parts(#{<<"output">> := Items}) when is_list(Items) ->
    lists:append([item_parts(I) || I <- Items]);
parts(_) ->
    [].

item_parts(#{<<"type">> := <<"message">>, <<"content">> := Content}) ->
    [{text, T} || #{<<"type">> := <<"output_text">>, <<"text">> := T} <- Content];
item_parts(#{<<"type">> := <<"function_call">>, <<"call_id">> := CallId, <<"name">> := Name} = I) ->
    [{tool_call, CallId, Name, maps:get(<<"arguments">>, I, <<>>)}];
item_parts(Item) ->
    [{opaque, openai, Item}].

body(#{model := Model, instructions := Instructions, input := Input, tools := Tools}) ->
    #{
        model => Model,
        instructions => Instructions,
        input => lists:append([entry_items(E) || E <- Input]),
        tools => [tool(T) || T <- Tools]
    }.

entry_items({user, Text}) ->
    [#{role => <<"user">>, content => [#{type => <<"input_text">>, text => Text}]}];
entry_items({tool_result, CallId, Output}) ->
    [#{type => <<"function_call_output">>, call_id => CallId, output => Output}];
entry_items({assistant, Parts}) ->
    lists:append([part_items(P) || P <- Parts]).

part_items({text, Text}) ->
    [#{role => <<"assistant">>, content => [#{type => <<"output_text">>, text => Text}]}];
part_items({tool_call, CallId, Name, Args}) ->
    [#{type => <<"function_call">>, call_id => CallId, name => Name, arguments => Args}];
part_items({opaque, openai, Item}) ->
    [Item];
part_items({opaque, _, _}) ->
    [].

tool(#{name := Name, description := Description, parameters := Parameters}) ->
    #{
        type => <<"function">>,
        name => Name,
        description => Description,
        parameters => Parameters,
        strict => true
    }.

api_key(Config) ->
    case os:getenv(maps:get(api_key_env, Config, "OPENAI_API_KEY")) of
        false -> {error, missing_api_key};
        "" -> {error, missing_api_key};
        Key -> {ok, list_to_binary(Key)}
    end.

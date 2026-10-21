-module(llm_fake).

%% A fake provider for tests and offline runs. The reply depends only on the
%% request, so a revived agent gets the same answer as the one that died.
%%
%% Config:
%%   delay   => ms between streamed events (default 20)
%%   chunk   => bytes per text delta (default 8)
%%   respond => fun((llm:request()) -> [llm:part()] | {error, term()})
%%
%% The default responder looks at the last input entry:
%%   {user, <<"bash: ", Cmd/binary>>} -> a bash tool call
%%   {user, <<"fail">>}               -> {error, fake_failure}
%%   {user, Text}                     -> echoes Text
%%   {tool_result, _, Output}         -> repeats the tool output

-behaviour(llm).

-export([start/2, cancel/1, respond/1]).

-ifdef(TEST).
-export([chunks/2]).
-endif.

-spec start(llm:request(), llm:config()) -> {ok, pid()}.
start(Request, Config) ->
    Owner = self(),
    {ok, spawn(fun() -> run(Owner, Request, Config) end)}.

-spec cancel(pid()) -> ok.
cancel(Ref) ->
    Ref ! cancel,
    ok.

run(Owner, Request, Config) ->
    OwnerRef = erlang:monitor(process, Owner),
    Respond = maps:get(respond, Config, fun respond/1),
    Events =
        case Respond(Request) of
            {error, Reason} ->
                [{error, Reason}];
            Parts ->
                lists:append([part_events(P, maps:get(chunk, Config, 8)) || P <- Parts]) ++
                    [{done, Parts}]
        end,
    stream(Owner, OwnerRef, Events, maps:get(delay, Config, 20)).

stream(_Owner, _OwnerRef, [], _Delay) ->
    ok;
stream(Owner, OwnerRef, [Event | Rest], Delay) ->
    receive
        cancel -> ok;
        {'DOWN', OwnerRef, process, _, _} -> ok
    after Delay ->
        Owner ! {llm, self(), Event},
        stream(Owner, OwnerRef, Rest, Delay)
    end.

part_events({text, Text}, Chunk) ->
    [{text_delta, D} || D <- chunks(Text, Chunk)];
part_events({tool_call, CallId, Name, Args}, _Chunk) ->
    [{tool_call_started, CallId, Name}, {tool_call, CallId, Name, Args}];
part_events({opaque, _, _}, _Chunk) ->
    [].

chunks(<<>>, _Size) ->
    [];
chunks(Bin, Size) when byte_size(Bin) =< Size ->
    [Bin];
chunks(Bin, Size) ->
    Chunk = string:slice(Bin, 0, Size),
    <<Chunk:(byte_size(Chunk))/binary, Rest/binary>> = Bin,
    [Chunk | chunks(Rest, Size)].

-spec respond(llm:request()) -> [llm:part()] | {error, term()}.

respond(#{input := Input}) ->
    %% Unique within a conversation, and the same on every replay.
    CallId = <<"call_", (integer_to_binary(length(Input)))/binary>>,
    case lists:last([none | Input]) of
        {user, <<"bash: ", Command/binary>>} ->
            [
                {text, <<"Running it.">>},
                {tool_call, CallId, <<"bash">>,
                    iolist_to_binary(json:encode(#{command => Command}))}
            ];
        {user, <<"fail">>} ->
            {error, fake_failure};
        {user, Text} ->
            [{text, <<"echo: ", Text/binary>>}];
        {tool_result, _, Output} ->
            [{text, <<"the tool said: ", Output/binary>>}];
        _ ->
            [{text, <<"ok">>}]
    end.

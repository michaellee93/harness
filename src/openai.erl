-module(openai).

-export([responses/2, models/1, cancel/1, output/1]).

-export_type([request/0, options/0, message/0, event_type/0, error_reason/0, item/0, output/0]).

-type item() ::
    message
    | {function_call, CallId :: binary(), Name :: binary(), Args :: binary()}
    | {other, Type :: binary()}.

-spec item(json()) -> item().
item(#{<<"item">> := #{<<"type">> := <<"message">>}}) ->
    message;
item(#{
    <<"item">> := #{<<"type">> := <<"function_call">>, <<"call_id">> := CallId, <<"name">> := Name} =
        I
}) ->
    {function_call, CallId, Name, maps:get(<<"arguments">>, I, <<>>)};
item(#{<<"item">> := #{<<"type">> := Type}}) ->
    {other, Type}.

-type output() ::
    {text, binary()}
    | {function_call, CallId :: binary(), Name :: binary(), Args :: binary()}
    | {other, Type :: binary()}.

%% The output items of a completed response, oldest first.
-spec output(json()) -> [output()].
output(#{<<"output">> := Items}) when is_list(Items) ->
    lists:append([output_item(I) || I <- Items]);
output(_) ->
    [].

output_item(#{<<"type">> := <<"message">>, <<"content">> := Content}) ->
    [{text, T} || #{<<"type">> := <<"output_text">>, <<"text">> := T} <- Content];
output_item(#{<<"type">> := <<"function_call">>, <<"call_id">> := CallId, <<"name">> := Name} = I) ->
    [{function_call, CallId, Name, maps:get(<<"arguments">>, I, <<>>)}];
output_item(#{<<"type">> := Type}) ->
    [{other, Type}].

-type request() :: pid().
-type headers() :: [{string(), string()}].
-type options() ::
    #{
        api_key => binary() | string(),
        base_url => binary() | string(),
        receiver => pid(),
        stream => boolean(),
        timeout => timeout(),
        headers => headers()
    }.
%% Decoded JSON, or the raw binary if it failed to decode.
-type json() :: json:decode_value() | binary().

-type event_suffix() :: atom() | {annotation, added} | {unknown, binary()}.
-type event_type() ::
    {response, atom()}
    | {response, atom(), event_suffix() | binary()}
    | {unknown, binary()}.

-type error_reason() ::
    cancelled
    | {http_error, integer(), binary()}
    | {httpc, term()}
    | {request_crash, error | exit | throw, term(), erlang:stacktrace()}
    | {unexpected, term()}.

-type message() ::
    {openai, request(), started | stream_end, headers()}
    | {openai, request(), stream_done, ok}
    | {openai, request(), event, event_type(), json()}
    | {openai, request(), event, {response, output_item, added | done}, item()}
    | {openai, request(), done, json()}
    | {openai, request(), error, error_reason()}.

-spec responses(json:encode_value(), options()) ->
    {ok, request()} | {error, missing_api_key | invalid_receiver}.
responses(Params, Options) ->
    start_request(post, <<"/v1/responses">>, Params, Options).

-spec models(options()) -> {ok, request()} | {error, missing_api_key | invalid_receiver}.
models(Options) ->
    start_request(get, <<"/v1/models">>, undefined, Options).

-spec cancel(request()) -> ok | {error, not_found}.
cancel(RequestPid) when is_pid(RequestPid) ->
    case is_process_alive(RequestPid) of
        true ->
            RequestPid ! cancel,
            ok;
        false ->
            {error, not_found}
    end.

start_request(Method, Path, Body, Options) ->
    case api_key(Options) of
        {ok, ApiKey} ->
            Parent = self(),
            Receiver = maps:get(receiver, Options, Parent),
            case is_pid(Receiver) of
                true ->
                    RequestPid =
                        spawn(fun() ->
                            request_process(Parent, Receiver, ApiKey, Method, Path, Body, Options)
                        end),
                    {ok, RequestPid};
                false ->
                    {error, invalid_receiver}
            end;
        Error ->
            Error
    end.

request_process(Parent, Receiver, ApiKey, Method, Path, Body, Options) ->
    ParentMonitor = erlang:monitor(process, Parent),
    try
        ok = ensure_httpc(),
        Url = iolist_to_binary([base_url(Options), Path]),
        Headers = headers(ApiKey, Options),
        NewBody =
            case {maps:get(stream, Options, false), Body} of
                {true, BodyMap} when is_map(BodyMap) ->
                    BodyMap#{stream => true};
                _ ->
                    Body
            end,
        Request = make_request(Method, Url, Headers, NewBody),
        HttpOptions = [{timeout, maps:get(timeout, Options, 60000)}],
        case httpc:request(Method, Request, HttpOptions, request_options(Options)) of
            {ok, HttpRef} ->
                request_loop(HttpRef, Receiver, Options, <<>>, ParentMonitor, false);
            {error, Reason} ->
                notify(Receiver, self(), {error, {httpc, Reason}})
        end
    catch
        Class:CatchReason:Stacktrace ->
            notify(Receiver, self(), {error, {request_crash, Class, CatchReason, Stacktrace}})
    after
        erlang:demonitor(ParentMonitor, [flush])
    end.

request_loop(HttpRef, Receiver, Options, Buffer, ParentMonitor, Done) ->
    receive
        cancel ->
            _ = httpc:cancel_request(HttpRef),
            notify(Receiver, self(), {error, cancelled});
        {'DOWN', ParentMonitor, process, _Parent, _Reason} ->
            _ = httpc:cancel_request(HttpRef),
            ok;
        {http, {HttpRef, stream_start, Headers}} ->
            notify(Receiver, self(), {started, Headers}),
            request_loop(HttpRef, Receiver, Options, Buffer, ParentMonitor, Done);
        {http, {HttpRef, stream, Chunk}} ->
            {Events, Remainder} = parse_sse(<<Buffer/binary, Chunk/binary>>),
            NewDone =
                lists:foldl(
                    fun(Event, AccDone) -> emit_event(Receiver, self(), Event, AccDone) end,
                    Done,
                    Events
                ),
            case NewDone of
                true ->
                    _ = httpc:cancel_request(HttpRef),
                    ok;
                false ->
                    request_loop(HttpRef, Receiver, Options, Remainder, ParentMonitor, false)
            end;
        {http, {HttpRef, stream_end, Headers}} ->
            case Done of
                false ->
                    notify(Receiver, self(), {stream_end, Headers});
                true ->
                    ok
            end;
        {http, {HttpRef, Result}} ->
            handle_result(Receiver, Result);
        _Other ->
            request_loop(HttpRef, Receiver, Options, Buffer, ParentMonitor, Done)
    end.

emit_event(Receiver, RequestPid, {done, _Name}, false) ->
    notify(Receiver, RequestPid, {stream_done, ok}),
    true;
emit_event(_Receiver, _RequestPid, {done, _Name}, true) ->
    true;
emit_event(Receiver, RequestPid, {event, Name, Data}, Done) ->
    notify(Receiver, RequestPid, {event, event_type(Name), Data}),
    case Name of
        <<"response.completed">> ->
            true;
        <<"response.failed">> ->
            true;
        <<"response.incomplete">> ->
            true;
        _ ->
            Done
    end.

handle_result(Receiver, {{_, Status, _}, _Headers, Body}) when
    Status >= 200, Status < 300
->
    notify(Receiver, self(), {done, decode_json(Body)});
handle_result(Receiver, {StatusLine, _Headers, Body}) ->
    notify(Receiver, self(), {error, {http_error, status_code(StatusLine), Body}});
handle_result(Receiver, {error, Reason}) ->
    notify(Receiver, self(), {error, {httpc, Reason}});
handle_result(Receiver, Other) ->
    notify(Receiver, self(), {error, {unexpected, Other}}).
notify(Receiver, RequestPid, {event, {response, output_item, Suff}, Data}) ->
    Receiver ! message(RequestPid, {event, {response, output_item, Suff}, item(Data)}),
    ok;
notify(Receiver, RequestPid, Message) ->
    Receiver ! message(RequestPid, Message),
    ok.

message(RequestPid, {started, Headers}) ->
    {openai, RequestPid, started, Headers};
message(RequestPid, {stream_done, Reason}) ->
    {openai, RequestPid, stream_done, Reason};
message(RequestPid, {stream_end, Headers}) ->
    {openai, RequestPid, stream_end, Headers};
message(RequestPid, {event, Name, Data}) ->
    {openai, RequestPid, event, Name, Data};
message(RequestPid, {done, Response}) ->
    {openai, RequestPid, done, Response};
message(RequestPid, {error, Reason}) ->
    {openai, RequestPid, error, Reason}.

event_type(<<"response.", Rest/binary>>) ->
    response_event(Rest);
event_type(Name) ->
    {unknown, Name}.

response_event(<<"created">>) ->
    {response, created};
response_event(<<"queued">>) ->
    {response, queued};
response_event(<<"in_progress">>) ->
    {response, in_progress};
response_event(<<"completed">>) ->
    {response, completed};
response_event(<<"failed">>) ->
    {response, failed};
response_event(<<"incomplete">>) ->
    {response, incomplete};
response_event(<<"output_item.", Rest/binary>>) ->
    {response, output_item, event_suffix(Rest)};
response_event(<<"content_part.", Rest/binary>>) ->
    {response, content_part, event_suffix(Rest)};
response_event(<<"output_text.", Rest/binary>>) ->
    {response, output_text, event_suffix(Rest)};
response_event(<<"refusal.", Rest/binary>>) ->
    {response, refusal, event_suffix(Rest)};
response_event(<<"function_call_arguments.", Rest/binary>>) ->
    {response, function_call_arguments, event_suffix(Rest)};
response_event(<<"file_search_call.", Rest/binary>>) ->
    {response, file_search_call, event_suffix(Rest)};
response_event(<<"web_search_call.", Rest/binary>>) ->
    {response, web_search_call, event_suffix(Rest)};
response_event(<<"code_interpreter_call.", Rest/binary>>) ->
    {response, code_interpreter_call, event_suffix(Rest)};
response_event(<<"code_interpreter_call_code.", Rest/binary>>) ->
    {response, code_interpreter_call_code, event_suffix(Rest)};
response_event(<<"image_generation_call.", Rest/binary>>) ->
    {response, image_generation_call, event_suffix(Rest)};
response_event(<<"mcp_call_arguments.", Rest/binary>>) ->
    {response, mcp_call_arguments, event_suffix(Rest)};
response_event(<<"mcp_call.", Rest/binary>>) ->
    {response, mcp_call, event_suffix(Rest)};
response_event(<<"mcp_list_tools.", Rest/binary>>) ->
    {response, mcp_list_tools, event_suffix(Rest)};
response_event(<<"reasoning_summary_part.", Rest/binary>>) ->
    {response, reasoning_summary_part, event_suffix(Rest)};
response_event(<<"reasoning_summary_text.", Rest/binary>>) ->
    {response, reasoning_summary_text, event_suffix(Rest)};
response_event(<<"reasoning_text.", Rest/binary>>) ->
    {response, reasoning_text, event_suffix(Rest)};
response_event(Rest) ->
    {response, unknown, Rest}.

event_suffix(<<"added">>) ->
    added;
event_suffix(<<"done">>) ->
    done;
event_suffix(<<"delta">>) ->
    delta;
event_suffix(<<"annotation.added">>) ->
    {annotation, added};
event_suffix(<<"in_progress">>) ->
    in_progress;
event_suffix(<<"searching">>) ->
    searching;
event_suffix(<<"completed">>) ->
    completed;
event_suffix(<<"failed">>) ->
    failed;
event_suffix(<<"interpreting">>) ->
    interpreting;
event_suffix(<<"generating">>) ->
    generating;
event_suffix(<<"partial_image">>) ->
    partial_image;
event_suffix(Rest) ->
    {unknown, Rest}.

request_options(Options) ->
    Base = [{sync, false}],
    case maps:get(stream, Options, false) of
        true ->
            [{stream, self}, {body_format, binary} | Base];
        false ->
            [{body_format, binary} | Base]
    end.

headers(ApiKey, Options) ->
    Accept =
        case maps:get(stream, Options, false) of
            true ->
                "text/event-stream";
            false ->
                "application/json"
        end,
    [
        {"authorization", "Bearer " ++ binary_to_list(ApiKey)},
        {"content-type", "application/json"},
        {"accept", Accept}
        | maps:get(headers, Options, [])
    ].

make_request(get, Url, Headers, _Body) ->
    {binary_to_list(Url), Headers};
make_request(post, Url, Headers, Body) ->
    {binary_to_list(Url), Headers, "application/json", json:encode(Body)}.

api_key(Options) ->
    case maps:get(api_key, Options, os:getenv("OPENAI_API_KEY")) of
        false ->
            {error, missing_api_key};
        <<>> ->
            {error, missing_api_key};
        "" ->
            {error, missing_api_key};
        Key when is_binary(Key) ->
            {ok, Key};
        Key when is_list(Key) ->
            {ok, list_to_binary(Key)}
    end.

base_url(Options) ->
    case maps:get(base_url, Options, "https://api.openai.com") of
        Url when is_binary(Url) ->
            Url;
        Url ->
            list_to_binary(Url)
    end.

decode_json(Body) when is_binary(Body) ->
    try
        json:decode(Body)
    catch
        _:_ ->
            Body
    end;
decode_json(Body) ->
    decode_json(iolist_to_binary(Body)).

status_code({_, Status, _}) ->
    Status;
status_code(Status) ->
    Status.

parse_sse(Buffer) ->
    Normalized = binary:replace(Buffer, <<"\r\n">>, <<"\n">>, [global]),
    Parts = binary:split(Normalized, <<"\n\n">>, [global]),
    case lists:reverse(Parts) of
        [Remainder | ReversedEvents] ->
            {lists:filtermap(fun parse_event/1, lists:reverse(ReversedEvents)), Remainder};
        [] ->
            {[], <<>>}
    end.

parse_event(Chunk) ->
    Lines = binary:split(Chunk, <<"\n">>, [global]),
    Name = field_value(<<"event:">>, Lines, <<"message">>),
    Data =
        iolist_to_binary([
            Value
         || Line <- Lines, {ok, Value} <- [line_field(<<"data:">>, Line)]
        ]),
    case Data of
        <<"[DONE]">> ->
            {true, {done, Name}};
        _ ->
            {true, {event, Name, decode_json(Data)}}
    end.

line_field(Prefix, Line) ->
    PrefixSize = byte_size(Prefix),
    case byte_size(Line) >= PrefixSize andalso binary:part(Line, 0, PrefixSize) =:= Prefix of
        true ->
            {ok, trim_space(binary:part(Line, PrefixSize, byte_size(Line) - PrefixSize))};
        false ->
            error
    end.

field_value(Prefix, Lines, Default) ->
    case lists:dropwhile(fun(Line) -> line_field(Prefix, Line) =:= error end, Lines) of
        [Line | _] ->
            {ok, Value} = line_field(Prefix, Line),
            Value;
        [] ->
            Default
    end.

trim_space(Value) ->
    re:replace(Value, <<"^[ ]|[ ]$">>, <<>>, [global, {return, binary}]).

ensure_httpc() ->
    _ =
        case ssl:start() of
            ok ->
                ok;
            {ok, _} ->
                ok;
            {error, {already_started, _}} ->
                ok
        end,
    case inets:start() of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {error, {already_started, _}} ->
            ok
    end.

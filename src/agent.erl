-module(agent).

-behaviour(gen_server).

-export([start_link/1, init/1, handle_cast/2, handle_call/3, handle_info/2, terminate/2]).

-define(TOOL_TIMEOUT, 30000).

-export_type([conv/0, conv_entry/0]).

%% What subscribers see. Provider formats stay inside the agent.
-type conv() :: #{
    history := [conv_entry()],
    pending := [{user, binary()}],
    streaming := [stream_item()],
    tools := [binary()],
    error := none | term(),
    phase := idle | streaming | awaiting_tools
}.

-type stream_item() ::
    {assistant, binary()}
    | {tool_call, CallId :: binary(), Name :: binary(), Args :: binary()}.
-type conv_entry() ::
    {user, binary()} | stream_item() | {tool_result, CallId :: binary(), binary()}.
-type active_turn() :: #{
    phase := streaming | awaiting_tools,
    request_pid := pid(),
    streaming := [stream_item()],
    tool_calls := map(),
    tool_results := [term()]
}.
-type turn() :: idle | active_turn().
-type entry() :: llm:entry().

-type message() ::
    {user, message, pid(), binary()}
    | {subscribe, pid()}
    | {unsubscribe, pid()}
    | {user, unqueue, pid()}
    | resume.
-type state(Turn) ::
    #{
        provider := llm:provider(),
        model := binary(),
        instructions := binary(),
        conv_id := binary(),
        epoch := pos_integer() | unsaved,
        turn := Turn,
        subscribers := #{pid() => reference()},
        input := [entry()],
        history := [conv_entry()],
        error := none | term(),
        pending := [{user, binary()}]
    }.
-type state() :: state(turn()).

-type down() ::
    {'DOWN', reference(), process, pid() | {atom(), node()}, term()}.

-type info_message() ::
    down() | llm:message() | {tool_cleanup, pid(), fun()} | {tool_timeout, pid()}.

%% user message
-spec cast(message(), state()) -> state().
cast({user, message, From, Msg}, #{turn := idle, pending := Pending} = State) ->
    NewState = State#{pending => [{user, Msg} | Pending]},
    call_llm(NewState);
cast(resume, #{turn := idle} = State) ->
    call_llm(State);
cast({user, message, _From, Msg}, #{pending := Pending} = State) ->
    State#{pending => [{user, Msg} | Pending]};
cast({user, unqueue, From}, #{pending := Pending} = State) ->
    From ! {unqueued, self(), lists:reverse(Pending)},
    State#{pending => []};
cast({unsubscribe, Pid}, #{subscribers := Subscribers} = State) when is_map_key(Pid, Subscribers) ->
    {Ref, Subs} = maps:take(Pid, Subscribers),
    erlang:demonitor(Ref, [flush]),
    State#{subscribers => Subs};
cast({unsubscribe, _Pid}, State) ->
    State;
cast({subscribe, Pid}, #{subscribers := Subscribers} = State) when is_map_key(Pid, Subscribers) ->
    State;
cast({subscribe, Pid}, #{subscribers := Subscribers} = State) ->
    Pid ! {conv, self(), conv(State)},
    State#{subscribers => Subscribers#{Pid => erlang:monitor(process, Pid)}};
%% catchall
cast(_Msg, State) ->
    State.

tools_in_progress(#{tool_calls := Calls}) ->
    map_size(Calls) =/= 0;
tools_in_progress(_) ->
    false.

start_link(#{conv_id := Id} = Opts) ->
    gen_server:start_link({via, global, {?MODULE, Id}}, ?MODULE, Opts, []).

-spec init(#{
    conv_id := binary(),
    revive => boolean(),
    provider => llm:provider(),
    model => binary(),
    instructions => binary()
}) ->
    {ok, state()} | ignore.
init(#{conv_id := Id} = Opts) ->
    process_flag(trap_exit, true),
    Provider = maps:get(provider, Opts, llm:default_provider()),
    State = #{
        provider => Provider,
        model => maps:get(model, Opts, llm:default_model(Provider)),
        instructions =>
            <<
                (maps:get(
                    instructions,
                    Opts,
                    <<
                        "You are a personal agent. Assist your users with whatever they "
                        "ask you to do"
                    >>
                ))/binary,
                "\n You are running in a distributed multinode setup. When you crash you can be revived anywhere. You should not assume you are running in the same directory or environment. You should check. Interrupted commands are not safe to retry without verification unless they are idempotent."
            >>,
        turn => idle,
        pending => [],
        input => [],
        history => [],
        conv_id => Id,
        epoch => unsaved,
        error => none,
        subscribers => #{}
    },
    NewState = load_existing_conversation(State),
    case unfinished(maps:get(input, NewState)) of
        true ->
            gen_server:cast(self(), resume),
            {ok, NewState};
        false ->
            case maps:get(revive, Opts, false) of
                true ->
                    release_ownership(NewState),
                    ignore;
                false ->
                    {ok, NewState}
            end
    end.

call_tool(Name, Args, OnCleanup) when is_binary(Args) ->
    call_tool(Name, json:decode(Args), OnCleanup);
call_tool(<<"get_weather">>, #{<<"city">> := City}, _OnCleanup) ->
    Result = weather:get_weather(City),
    {tool_result, Result};
call_tool(<<"bash">>, #{<<"command">> := Command}, OnCleanup) ->
    Result = computer:bash(Command, OnCleanup),
    {tool_result, Result}.

dispatch_tool(Name, CallId, Args, #{turn := #{tool_calls := ToolCalls} = Turn} = State) ->
    Agent = self(),
    OnCleanup = fun(Fun) -> Agent ! {tool_cleanup, self(), Fun} end,
    {Pid, Ref} =
        spawn_monitor(fun() ->
            exit(
                try
                    call_tool(Name, Args, OnCleanup)
                catch
                    Class:Reason -> {tool_crash, Class, Reason}
                end
            )
        end),
    erlang:send_after(?TOOL_TIMEOUT, self(), {tool_timeout, Pid}),
    State#{
        turn =>
            Turn#{
                tool_calls =>
                    ToolCalls#{
                        Pid =>
                            #{
                                ref => Ref,
                                name => Name,
                                call_id => CallId,
                                cleanup => nocleanup
                            }
                    }
            }
    }.

flush_to_history(#{pending := Pending, turn := idle} = State) ->
    push_history(Pending, State#{pending => []});
flush_to_history(#{pending := Pending, turn := Turn} = State) ->
    push_history(
        Pending ++ maps:get(tool_results, Turn, []),
        State#{turn => Turn#{tool_results => []}, pending => []}
    ).

%% Entries are newest first. input is what goes to OpenAI, history is the subscriber view of it.
-spec push_history([entry()], state()) -> state().
push_history([], State) ->
    State;
push_history(Entries, #{input := Input, history := History} = State) ->
    NewState = write_history(State, Entries),
    NewState#{
        input => Entries ++ Input,
        history => lists:append([lists:reverse(to_conv(E)) || E <- Entries]) ++ History
    }.

-spec to_conv(entry()) -> [conv_entry()].
to_conv({user, Msg}) ->
    [{user, Msg}];
to_conv({tool_result, CallId, Result}) ->
    [{tool_result, CallId, iolist_to_binary(Result)}];
to_conv({assistant, Parts}) ->
    [to_conv_part(P) || P <- Parts, element(1, P) =/= opaque].

to_conv_part({text, Text}) ->
    {assistant, Text};
to_conv_part({tool_call, CallId, Name, Args}) ->
    {tool_call, CallId, Name, Args}.

call_llm(#{provider := Provider} = State) ->
    NewState = flush_to_history(State),
    case llm:start(Provider, request(NewState)) of
        {ok, RequestPid} ->
            start_turn(RequestPid, NewState);
        {error, Reason} ->
            fail_turn(Reason, NewState)
    end.

handle_cast(Msg, State) ->
    NewState = cast(Msg, State),
    publish(State, NewState),
    {noreply, NewState}.

handle_info(Msg, State) ->
    NewState = info(Msg, State),
    publish(State, NewState),
    {noreply, NewState}.

-spec set_args(binary(), binary(), active_turn()) -> active_turn().
set_args(CallId, Args, #{streaming := Streaming} = Turn) ->
    Turn#{
        streaming => [
            case I of
                {tool_call, CallId, Name, _} -> {tool_call, CallId, Name, Args};
                S -> S
            end
         || I <- Streaming
        ]
    }.

-spec info(info_message(), state()) -> state().
%% llm failure
info({llm, Pid, {error, Reason}}, #{turn := #{request_pid := Pid}} = State) ->
    fail_turn(Reason, State);
%% llm delta
info({llm, Pid, {text_delta, Text}}, #{turn := #{request_pid := Pid} = Turn} = State) ->
    State#{turn => add_delta(Turn, Text)};
%% llm tool call
info(
    {llm, Pid, {tool_call_started, CallId, Name}},
    #{turn := #{request_pid := Pid, streaming := Streaming} = Turn} = State
) ->
    State#{turn => Turn#{streaming => [{tool_call, CallId, Name, <<>>} | Streaming]}};
info(
    {llm, Pid, {tool_call, CallId, Name, Args}},
    #{turn := #{request_pid := Pid} = Turn} = State
) ->
    dispatch_tool(Name, CallId, Args, State#{turn => set_args(CallId, Args, Turn)});
%% llm done
info({llm, Pid, {done, Parts}}, #{turn := #{request_pid := Pid} = Turn} = State) ->
    maybe_continue((push_history([{assistant, Parts}], State))#{turn => Turn#{streaming => []}});
%% tool results
info(
    {'DOWN', _Ref, process, Pid, Exit},
    #{turn := #{phase := streaming, tool_calls := Calls} = Turn} = State
) when
    is_map_key(Pid, Calls)
->
    {NewTurn, Call} = complete_tool(Pid, Turn, Exit),
    cleanup_crashed(Exit, Call),
    State#{turn => NewTurn};
info(
    {'DOWN', _Ref, process, Pid, Exit},
    #{turn := #{phase := awaiting_tools, tool_calls := Calls} = Turn} = State
) when
    is_map_key(Pid, Calls)
->
    {NewTurn, Call} = complete_tool(Pid, Turn, Exit),
    cleanup_crashed(Exit, Call),
    case tools_in_progress(NewTurn) of
        true ->
            State#{turn => NewTurn};
        false ->
            call_llm(State#{turn => NewTurn})
    end;
% subscriber crashed
info(
    {'DOWN', _Ref, process, Pid, _Exit},
    #{subscribers := Subscribers} = State
) when
    is_map_key(Pid, Subscribers)
->
    State#{subscribers => maps:remove(Pid, Subscribers)};
%% tool cleanup
info({tool_cleanup, Pid, Fun}, #{turn := #{tool_calls := Calls} = Turn} = State) when
    is_map_key(Pid, Calls)
->
    CallMap = maps:get(Pid, Calls),
    State#{turn => Turn#{tool_calls => Calls#{Pid => CallMap#{cleanup => Fun}}}};
%% tool timeout, the 'DOWN' handlers above pick up the exit
info({tool_timeout, Pid}, #{turn := #{tool_calls := Calls}} = State) when
    is_map_key(Pid, Calls)
->
    exit(Pid, {timeout, ?TOOL_TIMEOUT}),
    State;
info(_Whatever, State) ->
    State.

start_turn(RequestPid, S) ->
    S#{
        error => none,
        turn =>
            #{
                phase => streaming,
                request_pid => RequestPid,
                streaming => [],
                tool_results => [],
                tool_calls => #{}
            }
    }.

end_turn(S) ->
    S#{turn => idle}.

cancel_tools(#{tool_calls := Calls}) ->
    maps:foreach(
        fun(Pid, #{ref := Ref} = Call) ->
            erlang:demonitor(Ref, [flush]),
            exit(Pid, kill),
            run_cleanup(Call)
        end,
        Calls
    );
cancel_tools(_) ->
    ok.

fail_turn(Reason, #{turn := Turn} = S) ->
    cancel_tools(Turn),
    end_turn(S#{error => Reason}).

% continue
-spec maybe_continue(state(active_turn())) -> state().
maybe_continue(#{turn := Turn} = State) ->
    case tools_in_progress(Turn) of
        true ->
            State#{turn => Turn#{phase => awaiting_tools}};
        false ->
            end_or_continue(State)
    end.

run_cleanup(#{cleanup := nocleanup}) ->
    ok;
run_cleanup(#{cleanup := Fun}) ->
    Fun();
run_cleanup(_) ->
    ok.

% end or continue the llm calls if pending messages or tool results
end_or_continue(
    #{pending := [], turn := #{tool_results := []}} =
        State
) ->
    end_turn(State);
end_or_continue(State) ->
    call_llm(State).

cleanup_crashed({tool_result, _}, _Call) ->
    ok;
cleanup_crashed(_Crash, Call) ->
    run_cleanup(Call).

complete_tool(Pid, #{tool_results := Results, tool_calls := Calls} = Turn, Exit) ->
    {#{call_id := CallId} = Call, Remaining} = maps:take(Pid, Calls),
    Output =
        case Exit of
            {tool_result, Result} ->
                Result;
            {tool_crash, Class, Reason} ->
                unicode:characters_to_binary(
                    io_lib:format("Tool crashed: ~p ~0tp", [Class, Reason])
                );
            Crash ->
                unicode:characters_to_binary(
                    io_lib:format("Tool crashed: ~0tp", [Crash])
                )
        end,
    {
        Turn#{
            tool_calls => Remaining,
            tool_results => [{tool_result, CallId, Output} | Results]
        },
        Call
    }.

-spec request(state()) -> llm:request().
request(#{model := Model, instructions := Instructions, input := Input}) ->
    #{
        model => Model,
        instructions => Instructions,
        input => lists:reverse(Input),
        tools => [weather:tool()] ++ computer:tool()
    }.

%% Text after a tool call starts a new assistant item.
-spec add_delta(active_turn(), binary()) -> active_turn().
add_delta(#{streaming := [{assistant, Msg} | Rest]} = Turn, Delta) ->
    Turn#{streaming => [{assistant, <<Msg/binary, Delta/binary>>} | Rest]};
add_delta(#{streaming := Streaming} = Turn, Delta) ->
    Turn#{streaming => [{assistant, Delta} | Streaming]}.

handle_call(_Msg, _From, State) -> {reply, ok, State}.

-spec publish(state(), state()) -> ok.
publish(OldState, #{subscribers := Subs} = NewState) ->
    OldConv = conv(OldState),
    NewConv = conv(NewState),
    Changed = maps:filter(fun(K, V) -> V =/= maps:get(K, OldConv) end, NewConv),
    case map_size(Changed) of
        0 -> ok;
        _ -> [P ! {conv, self(), Changed} || P <- maps:keys(Subs)]
    end,
    ok.

-spec conv(state()) -> conv().
conv(#{history := History, pending := Pending, turn := Turn, error := Error}) ->
    {Phase, Streaming, Tools} = conv_turn(Turn),
    #{
        history => History,
        pending => Pending,
        streaming => Streaming,
        tools => Tools,
        error => Error,
        phase => Phase
    }.

-spec conv_turn(turn()) -> {idle | streaming | awaiting_tools, [stream_item()], [binary()]}.
conv_turn(idle) ->
    {idle, [], []};
conv_turn(#{phase := Phase, streaming := Items, tool_calls := Calls}) ->
    {Phase, Items, [Name || #{name := Name} <- maps:values(Calls)]}.

load_existing_conversation(#{conv_id := Id} = State) ->
    case conversation:claim(Id) of
        {ok, Epoch} ->
            {ok, C, E} = conversation:load(Id),
            Input = lists:reverse([upgrade_entry(Entry) || Entry <- E]),
            Loaded = State#{
                epoch => Epoch,
                provider => maps:get(provider, C),
                model => maps:get(model, C),
                input => Input,
                instructions => maps:get(instructions, C),
                history => lists:append([lists:reverse(to_conv(N)) || N <- Input])
            },
            interrupt_unanswered(Loaded);
        {error, not_found} ->
            State;
        {error, Reason} ->
            exit(Reason)
    end.

%% Conversations stored before the llm behaviour hold OpenAI's raw response.
-spec upgrade_entry(term()) -> entry().
upgrade_entry({assistant, Response}) when is_map(Response) ->
    {assistant, llm_openai:parts(Response)};
upgrade_entry(Entry) ->
    Entry.

write_history(#{conv_id := Id, epoch := unsaved} = State, Entries) ->
    {ok, {_, Epoch}} = conversation:create(
        Id,
        maps:with([provider, model, instructions], State),
        lists:reverse(Entries)
    ),
    State#{epoch => Epoch};
write_history(#{conv_id := Id, epoch := Epoch} = State, Entries) ->
    {ok, _} = conversation:append(Id, Epoch, lists:reverse(Entries)),
    State.

interrupt_unanswered(#{input := Input} = State) ->
    Answered = [CallId || {tool_result, CallId, _} <- Input],
    Calls = [
        CallId
     || {assistant, Parts} <- Input,
        {tool_call, CallId, _, _} <- Parts
    ],
    push_history(
        [
            {tool_result, CallId, <<"interrupted">>}
         || CallId <- Calls, not lists:member(CallId, Answered)
        ],
        State
    ).

save_on_exit(_Reason, #{turn := #{phase := awaiting_tools, tool_results := Results}} = State) ->
    release_ownership(push_history(Results, State)),
    ok;
save_on_exit(_Reason, State) ->
    release_ownership(State),
    ok.

release_ownership(#{conv_id := Id, epoch := Epoch}) ->
    conversation:release(Id, Epoch).

unfinished([{assistant, _} | _]) -> false;
unfinished([_ | _]) -> true;
unfinished([]) -> false.

terminate(Reason, #{turn := Turn} = State) ->
    cancel_tools(Turn),
    save_on_exit(Reason, State),
    ok.

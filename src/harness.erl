-module(harness).

-export([main/1]).

-ifdef(TEST).
-export([update/2, render/1]).
-endif.

-type agent_status() :: {running, node()} | {interrupted, node()}.
-type state() :: #{
    conv := agent:conv() | none,
    agent => pid(),
    conv_id => binary(),
    agents => [{binary(), agent_status()}],
    text => binary(),
    last_error => {no_command, binary()} | not_connected
}.

cli_spec() ->
    #{
        help => "a rustic agent harness",
        arguments => [
            #{
                name => node_name,
                help => "The name of the erlang node the harness will run on",
                type => binary
            },
            #{
                name => session,
                help => "A session you want to resume",
                type => binary,
                required => false
            },
            #{
                name => provider,
                long => "-provider",
                short => $p,
                help => "the llm provider for new conversations (openai, fake, ...)",
                type => binary,
                required => false
            },
            #{
                name => headless,
                long => "-headless",
                short => $l,
                help => "run the node without the tui",
                type => boolean,
                default => false,
                action => {store, true}
            }
        ]
    }.

main(Args) ->
    case argparse:parse(Args, cli_spec(), #{progname => harness}) of
        {ok, Opts, _, _} ->
            start(Opts);
        {error, Reason} ->
            usage(Reason)
    end.

start(#{node_name := Name} = Opts) ->
    start_node(Name),
    ok = set_provider(Opts),
    case application:ensure_all_started(harness) of
        {ok, _} ->
            run(Opts);
        {error, Reason} ->
            io:format(standard_error, "Could not start harness: ~p~n", [Reason]),
            halt(1)
    end.

%% Loaded first so the .app env doesn't overwrite our choice.
set_provider(#{provider := Name}) ->
    ok = application:load(harness),
    Providers = application:get_env(harness, providers, #{}),
    case [P || P <- maps:keys(Providers), atom_to_binary(P) =:= Name] of
        [Provider] ->
            application:set_env(harness, default_provider, Provider);
        [] ->
            io:format(standard_error, "Unknown provider ~ts, expected one of ~p~n", [
                Name, maps:keys(Providers)
            ]),
            halt(1)
    end;
set_provider(_) ->
    ok.

start_node(Name) ->
    application:set_env(kernel, net_ticktime, 4),
    {ok, _} = net_kernel:start(binary_to_atom(Name), #{name_domain => shortnames}),
    application:set_env(mnesia, dir, "./data_" ++ binary_to_list(Name)),
    logger:remove_handler(default),
    logger:add_handler(file, logger_std_h, #{config => #{file => "logs/harness.log"}}).

run(#{headless := true}) ->
    receive
    after infinity -> ok
    end;
run(#{node_name := Name} = Opts) ->
    ConvId = maps:get(session, Opts, conversation:new_id()),
    ok = shell:start_interactive({noshell, raw}),
    io:setopts([binary]),
    process_flag(trap_exit, true),
    {ok, ViewPid} = create_view(),
    {ok, ModelPid} = create_model(ViewPid, ConvId),
    Reader = spawn_link(fun() -> read_loop(ModelPid) end),
    Reason = wait(Reader),
    application:stop(harness),
    application:stop(mnesia),
    shell:start_interactive({noshell, cooked}),
    report(Reason, Name).

usage(Reason) ->
    io:format(standard_error, "~ts~n~n~ts", [
        argparse:format_error(Reason),
        argparse:help(cli_spec(), #{progname => harness})
    ]),
    halt(1).

report(normal, _Name) ->
    ok;
report({normal, LastId}, Name) ->
    io:format("~nto resume session run\n\t\t\tharness ~ts ~ts~n", [Name, LastId]);
report(Reason, _Name) ->
    io:format(standard_error, "crashed: ~p\r~n", [Reason]).

wait(Reader) ->
    receive
        {'EXIT', _Pid, Reason} ->
            exit(Reader, kill),
            Reason
    end.

map_input(<<127>>) ->
    {key, backspace};
map_input(<<10>>) ->
    {key, enter};
map_input(<<13>>) ->
    {key, enter};
map_input(<<27, "[A">>) ->
    {key, up};
map_input(<<27, "[B">>) ->
    {key, down};
map_input(<<27, "[C">>) ->
    {key, right};
map_input(<<27, "[D">>) ->
    {key, left};
map_input(Chars) ->
    {text, Chars}.

read_loop(ModelPid) ->
    case io:get_chars("", 1) of
        eof ->
            ok;
        {error, Reason} ->
            exit({io_error, Reason});
        <<27>> ->
            % TODO: fix. BAD - should parse until we get a terminating byte
            Seq = io:get_chars("", 2),
            ModelPid ! map_input(<<27, Seq/binary>>),
            read_loop(ModelPid);
        Chars ->
            ModelPid ! map_input(Chars),
            read_loop(ModelPid)
    end.

run_effect(quit) ->
    exit(normal);
run_effect({quit, Id}) ->
    exit({normal, Id});
run_effect({unqueue, AgentPid}) ->
    gen_server:cast(AgentPid, {user, unqueue, self()});
run_effect({open_conversation, new}) ->
    run_effect({open_conversation, conversation:new_id()});
run_effect({open_conversation, Id}) ->
    Pid =
        case agent_sup:start_agent(#{conv_id => Id}) of
            {ok, New} -> New;
            {error, {already_started, P}} -> P
        end,
    self() ! {agent_started, Id, Pid};
run_effect({subscribe, AgentPid}) ->
    gen_server:cast(AgentPid, {subscribe, self()});
run_effect({unsubscribe, AgentPid}) ->
    gen_server:cast(AgentPid, {unsubscribe, self()});
run_effect({send_agent_msg, AgentPid, Text}) ->
    gen_server:cast(AgentPid, {user, message, self(), unicode:characters_to_binary(Text)});
run_effect(list_agents) ->
    self() ! {agents, list_agents()}.

-spec list_agents() -> [{binary(), agent_status()}].
list_agents() ->
    [
        {Id,
            case global:whereis_name({agent, Id}) of
                Pid when is_pid(Pid) -> {running, node(Pid)};
                undefined -> {interrupted, Owner}
            end}
     || {Id, Owner} <- conversation:held()
    ].

update({agent_started, Id, Pid}, State) ->
    {State#{agent => Pid, conv_id => Id}, [{subscribe, Pid}]};
update({conv, AgentPid, NewConv}, #{conv := ConvState, agent := AgentPid} = State) ->
    Conv =
        case ConvState of
            none -> NewConv;
            OldConv -> maps:merge(OldConv, NewConv)
        end,
    {State#{conv => Conv}, []};
update({conv, _, _}, State) ->
    {State, []};
update({unqueued, AgentPid, []}, #{agent := AgentPid} = State) ->
    {State, []};
update({unqueued, AgentPid, Unqueued}, #{agent := AgentPid} = State) ->
    Taken = [M || {user, M} <- Unqueued],
    Draft = [T || T <- [maps:get(text, State, <<"">>)], T =/= <<"">>],
    {State#{text => iolist_to_binary(lists:join(<<"\n">>, Taken ++ Draft))}, []};
update({unqueued, _, _}, State) ->
    {State, []};
update({agents, Agents}, State) ->
    {State#{agents => Agents}, []};
update({text, Chars}, State) ->
    Text = maps:get(text, State, <<"">>),
    {State#{text => <<Text/binary, Chars/binary>>}, []};
update({key, backspace}, State) ->
    case maps:get(text, State, <<"">>) of
        <<"">> ->
            {State, []};
        Text ->
            {State#{text => string:slice(Text, 0, string:length(Text) - 1)}, []}
    end;
update({key, enter}, State0) ->
    State = maps:remove(agents, clear_error(State0)),
    case maps:get(text, State, <<"">>) of
        <<"">> ->
            {State, []};
        <<"/", Cmd/binary>> ->
            command(Cmd, State);
        Text ->
            case State of
                #{agent := AgentPid} ->
                    {State#{text => <<"">>}, [{send_agent_msg, AgentPid, Text}]};
                %% the agent hasn't started yet, keep the draft
                _ ->
                    {State#{last_error => not_connected}, []}
            end
    end;
%% unlike /unqueue, keep whatever is in the prompt
update({key, up}, #{agent := AgentPid} = State) ->
    {State, [{unqueue, AgentPid}]};
update({key, up}, State) ->
    {State, []};
update({key, _}, State) ->
    {State, []}.

-spec loop(pid(), state()) -> no_return().
loop(ViewPid, State) ->
    receive
        Msg ->
            {NewState, Effects} = update(Msg, State),
            lists:foreach(fun run_effect/1, Effects),
            ViewPid ! {draw, NewState},
            loop(ViewPid, NewState)
    end.

-spec render(state()) -> dynamic().
render(#{conv := none} = State) ->
    ["\e[2J\e[H", render_agents(maps:get(agents, State, none)), render_prompt(State)];
render(#{conv := Conv} = State) ->
    #{
        history := History,
        pending := Pending,
        streaming := Streaming,
        tools := Tools,
        phase := Phase,
        error := ConvError
    } = Conv,
    [
        "\e[2J\e[H",
        [render_entry(E) || E <- lists:reverse(Streaming ++ History)],
        render_phase(Phase, Tools),
        render_pending(Pending),
        render_error(ConvError),
        render_error(maps:get(last_error, State, none)),
        render_agents(maps:get(agents, State, none)),
        render_prompt(State)
    ].

render_agents(none) ->
    [];
render_agents([]) ->
    <<"No agents\r\n">>;
render_agents(Agents) ->
    [
        <<"Agents:\r\n">>,
        [[<<"  ">>, Id, <<"  ">>, agent_status(Status), <<"\r\n">>] || {Id, Status} <- Agents]
    ].

agent_status({running, Node}) ->
    [<<"running on ">>, atom_to_binary(Node)];
agent_status({interrupted, Node}) ->
    [<<"interrupted (was on ">>, atom_to_binary(Node), <<")">>].

render_prompt(State) ->
    [<<"> ">>, crlf(maps:get(text, State, <<"">>))].

render_entry({tool_result, _CallId, Result}) ->
    render_message({tool_result, preview(Result)});
render_entry({tool_call, _CallId, Name, Args}) ->
    render_message({tool_call, tool_summary(Name, Args)});
render_entry({Role, Text}) ->
    render_message({Role, Text}).

%% args are <<>> until output_item.done fills them in
tool_summary(Name, <<>>) ->
    Name;
tool_summary(<<"bash">> = Name, Args) ->
    [Name, <<" $ ">>, short(arg(<<"command">>, Args))];
tool_summary(<<"get_weather">> = Name, Args) ->
    [Name, <<" ">>, arg(<<"city">>, Args)];
tool_summary(Name, Args) ->
    [Name, <<" ">>, short(Args)].

arg(Key, Args) ->
    try json:decode(Args) of
        #{Key := Value} when is_binary(Value) ->
            Value;
        _ ->
            Args
    catch
        _:_ ->
            Args
    end.

%% first line, at most 80 characters
short(Text) ->
    [Line | Rest] = string:split(Text, <<"\n">>),
    case Rest =/= [] orelse string:length(Line) > 80 of
        true ->
            [string:slice(Line, 0, 80), <<"…"/utf8>>];
        false ->
            Line
    end.

%% the first few lines of a tool result, each cut to 80 characters
preview(Text) ->
    Lines = string:split(string:trim(Text, trailing), <<"\n">>, all),
    {Shown, Hidden} = lists:split(min(3, length(Lines)), Lines),
    More =
        case length(Hidden) of
            0 ->
                [];
            N ->
                [[<<"… "/utf8>>, integer_to_binary(N), <<" more lines">>]]
        end,
    lists:join(<<"\n  ">>, [short(L) || L <- Shown] ++ More).

render_phase(idle, _Tools) ->
    [];
render_phase(streaming, _Tools) ->
    <<"Working\r\n">>;
render_phase(awaiting_tools, Tools) ->
    [<<"Running: ">>, lists:join(<<", ">>, Tools), <<"\r\n">>].

render_pending([]) ->
    [];
render_pending(Pending) ->
    [
        lists:join(<<"\r\n">>, [
            <<"Queued:">> | [crlf(Msg) || {user, Msg} <- lists:reverse(Pending)]
        ]),
        <<"\r\n">>
    ].

render_error(none) ->
    [];
render_error(Reason) ->
    [<<"Error: ">>, error_to_binary(Reason), <<"\r\n">>].

-spec latest_draw(state()) -> state().
latest_draw(State) ->
    receive
        {draw, NewerState} ->
            latest_draw(NewerState)
    after 0 ->
        State
    end.

view() ->
    io:put_chars(render(#{conv => none})),
    view_loop().

view_loop() ->
    receive
        {draw, State} ->
            NewState = latest_draw(State),
            io:put_chars(render(NewState)),
            view_loop()
    end.

create_model(ViewPid, ConvId) ->
    Pid = spawn_link(fun() ->
        run_effect({open_conversation, ConvId}),
        loop(ViewPid, #{conv => none})
    end),
    register(model, Pid),
    {ok, Pid}.

create_view() ->
    Pid = spawn_link(fun view/0),
    register(view, Pid),
    {ok, Pid}.

command(<<"quit">>, #{conv := none} = State) ->
    {State#{text => <<"">>}, [quit]};
command(<<"quit">>, #{conv := #{history := History}, conv_id := Id} = State) ->
    {State#{text => <<"">>}, [
        case History of
            [] -> quit;
            _ -> {quit, Id}
        end
    ]};
command(<<"unqueue">>, #{agent := AgentPid} = State) ->
    {State#{text => <<"">>}, [{unqueue, AgentPid}]};
command(<<"new">>, #{agent := AgentPid} = State) ->
    {maps:remove(agent, State#{text => <<"">>, conv => none}), [
        {unsubscribe, AgentPid}, {open_conversation, new}
    ]};
command(<<"list">>, State) ->
    {State#{text => <<"">>}, [list_agents]};
command(<<"resume ", Id/binary>>, #{agent := AgentPid} = State) ->
    {maps:remove(agent, State#{text => <<"">>, conv => none}), [
        {unsubscribe, AgentPid}, {open_conversation, Id}
    ]};
command(Cmd, State) when is_binary(Cmd) ->
    {State#{last_error => {no_command, Cmd}}, []}.

render_message({Role, Text}) ->
    [role_name(Role), <<": ">>, crlf(Text), <<"\r\n\r\n">>].

crlf(Text) ->
    string:replace(Text, <<"\n">>, <<"\r\n">>, all).

role_name(user) ->
    <<"You">>;
role_name(assistant) ->
    <<"Agent">>;
role_name(tool_call) ->
    <<"Tool Call">>;
role_name(tool_result) ->
    <<"Result">>.

clear_error(State) ->
    maps:remove(last_error, State).

error_to_binary({no_command, Cmd}) when is_binary(Cmd) ->
    <<"no ", Cmd/binary, " command">>;
error_to_binary(not_connected) ->
    <<"not connected to an agent yet">>;
error_to_binary(E) ->
    unicode:characters_to_binary(
        io_lib:format("~0tp", [E])
    ).

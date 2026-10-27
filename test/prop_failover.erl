-module(prop_failover).
-include_lib("proper/include/proper.hrl").

-compile([export_all, nowarn_export_all]).

-define(DIR, "./_build/test/failover").
-define(IDS, [<<"a">>, <<"b">>, <<"c">>]).

prop_failover() ->
    ?FORALL(
        Cmds,
        commands(?MODULE),
        begin
            setup(),
            {History, State, Result, Violations} =
                try
                    {H, S, R} = run_commands(?MODULE, Cmds),
                    {H, S, R, settle(S)}
                after
                    teardown()
                end,
            ?WHENFAIL(
                print(Cmds, History, State, Result, Violations),
                aggregate(command_names(Cmds), Result =:= ok andalso Violations =:= [])
            )
        end
    ).

initial_state() -> #{up => [1, 2, 3], cut => none}.

command(#{up := Up, cut := Cut}) ->
    Down = [1, 2, 3] -- Up,
    frequency(
        [
            {3, {call, ?MODULE, start_agent, [elements(Up), elements(?IDS)]}},
            {5, {call, ?MODULE, message, [elements(Up), elements(?IDS)]}},
            {3, {call, ?MODULE, slow_tool, [elements(Up), elements(?IDS)]}},
            {3, {call, ?MODULE, pause, [elements([50, 200, 1000])]}}
        ] ++
            [{1, {call, ?MODULE, kill, [elements(Up)]}} || length(Up) > 1, not skipped(kill)] ++
            [{2, {call, ?MODULE, restart, [elements(Down)]}} || Down =/= [], Cut =:= none] ++
            [{1, {call, ?MODULE, isolate, [elements(Up)]}} || Cut =:= none] ++
            [{1, {call, ?MODULE, isolate_all, []}} || Cut =:= none, not skipped(isolate_all)] ++
            [{2, {call, ?MODULE, heal, []}} || Cut =/= none]
    ).

skipped(Cmd) ->
    lists:member(atom_to_list(Cmd), string:split(os:getenv("FAILOVER_SKIP", ""), ",", all)).

precondition(#{up := Up}, {call, _, kill, [N]}) ->
    lists:member(N, Up) andalso length(Up) > 1;
precondition(#{up := Up, cut := Cut}, {call, _, restart, [N]}) ->
    not lists:member(N, Up) andalso Cut =:= none;
precondition(#{cut := Cut}, {call, _, isolate_all, []}) ->
    Cut =:= none;
precondition(#{up := Up, cut := Cut}, {call, _, isolate, [N]}) ->
    lists:member(N, Up) andalso Cut =:= none;
precondition(#{cut := Cut}, {call, _, heal, []}) ->
    Cut =/= none;
precondition(#{up := Up}, {call, _, F, [N | _]}) when
    F =:= start_agent; F =:= message; F =:= slow_tool
->
    lists:member(N, Up);
precondition(_, _) ->
    true.

next_state(#{up := Up} = S, _, {call, _, kill, [N]}) -> S#{up := Up -- [N]};
next_state(#{up := Up} = S, _, {call, _, restart, [N]}) -> S#{up := lists:sort([N | Up])};
next_state(S, _, {call, _, isolate, [N]}) -> S#{cut := {alone, N}};
next_state(S, _, {call, _, isolate_all, []}) -> S#{cut := all};
next_state(S, _, {call, _, heal, []}) -> S#{cut := none};
next_state(S, _, _) -> S.

postcondition(_, {call, _, F, _}, Res) when
    %% agents can fail, but nemesis must do what it says.
    F =:= heal; F =:= isolate; F =:= isolate_all; F =:= restart
->
    Res =:= ok;
postcondition(_, _, _) ->
    true.

start_agent(N, Id) ->
    try_call(N, agent_sup, start_agent, [#{conv_id => Id, provider => fake}]).

message(N, Id) -> send(N, Id, <<"hi">>).

slow_tool(N, Id) ->
    Log = log_file(),
    send(
        N,
        Id,
        iolist_to_binary([
            "bash: R=$RANDOM$RANDOM; ",
            ["echo \"start ", Id, " $R $(date +%s%N)\" >> ", Log, "; "],
            "sleep 1; ",
            ["echo \"end ", Id, " $R $(date +%s%N)\" >> ", Log]
        ])
    ).

send(N, Id, Text) ->
    case try_call(N, global, whereis_name, [{agent, Id}]) of
        Pid when is_pid(Pid) ->
            try_call(N, gen_server, cast, [Pid, {user, message, Pid, Text}]);
        Other ->
            {no_agent, Other}
    end.

pause(Ms) -> timer:sleep(Ms).

kill(N) ->
    %calls halt
    peer:stop(peer_of(N)),
    set_peer(N, undefined).

restart(N) ->
    start_node(N),
    ok.

isolate(N) ->
    Up = up(),
    [cut(N, O) || O <- Up, O =/= N],
    wait_split([[N], Up -- [N]]).

isolate_all() ->
    Up = up(),
    [cut(A, B) || A <- Up, B <- Up, A < B],
    wait_split([[N] || N <- Up]).

heal() ->
    Up = up(),
    Cookie = list_to_atom(cookie()),
    %% Down nodes too, so they can rejoin when they restart.
    [call(A, erlang, set_cookie, [node_of(B), Cookie]) || A <- Up, B <- [1, 2, 3], A =/= B],
    [call(A, net_kernel, connect_node, [node_of(B)]) || A <- Up, B <- Up, A < B],
    wait_merged(Up).

%% heal everything
settle(#{cut := Cut}) ->
    Settled =
        case Cut =:= none orelse heal() of
            true -> settle_nodes();
            ok -> settle_nodes();
            NotMerged -> [NotMerged]
        end,
    timer:sleep(1500),
    overlaps() ++ Settled.

settle_nodes() ->
    [start_node(N) || N <- [1, 2, 3], peer_of(N) =:= undefined],
    case wait_merged([1, 2, 3]) of
        ok -> check_eventually();
        NotMerged -> [NotMerged]
    end.

check_eventually() ->
    try
        wait_until(fun() -> check() =:= [] end, 100),
        []
    catch
        error:timeout -> check()
    end.

%% a conversation owned by a node must have its agent running on that node.
check() ->
    case try_call(1, conversation, held, []) of
        Held when is_list(Held) ->
            [
                {orphaned, Id, Owner, Agent}
             || {Id, Owner} <- Held,
                Agent <- [call(1, global, whereis_name, [{agent, Id}])],
                not (is_pid(Agent) andalso node(Agent) =:= Owner)
            ];
        Error ->
            [{unreadable, Error}]
    end.

%% one agent runs its tools one at a time
overlaps() ->
    Runs = tool_runs(),
    [
        {overlap, Id, A, B}
     || {Id, A = {_, S1, E1}} <- Runs,
        {Id2, B = {_, S2, E2}} <- Runs,
        Id =:= Id2,
        A < B,
        S1 < E2,
        S2 < E1
    ].

tool_runs() ->
    Lines =
        case file:read_file(log_file()) of
            {ok, Bin} ->
                [string:split(L, " ", all) || L <- string:split(Bin, "\n", all), L =/= <<>>];
            {error, enoent} ->
                []
        end,
    Starts = #{{Id, R} => T || [<<"start">>, Id, R, T] <- Lines},
    [
        {Id, {R, binary_to_integer(maps:get({Id, R}, Starts)), binary_to_integer(T)}}
     || [<<"end">>, Id, R, T] <- Lines, is_map_key({Id, R}, Starts)
    ].

print(Cmds, History, State, Result, Violations) ->
    io:format("~nResult: ~p~nState: ~p~n~nSteps:~n", [Result, State]),
    [
        io:format("  ~0p~n    -> ~0p~n", [Call, Res])
     || {{set, _, Call}, {_, Res}} <- lists:zip(Cmds, History, trim)
    ],
    io:format("~nViolations:~n"),
    [io:format("  ~0p~n", [V]) || V <- Violations],
    ok.

setup() ->
    _ = file:del_dir_r(?DIR),
    ok = filelib:ensure_path(?DIR),
    Cookie = "failover_" ++ integer_to_list(erlang:unique_integer([positive])),
    Names = list_to_tuple([peer:random_name() || _ <- [1, 2, 3]]),
    persistent_term:put(?MODULE, #{
        cookie => Cookie,
        names => Names,
        peers => {undefined, undefined, undefined},
        log => filename:absname(?DIR ++ "/tools.log")
    }),
    [start_node(N) || N <- [1, 2, 3]],
    %% Until global has synced, two nodes can both register the same agent.
    [call(N, global, sync, []) || N <- [1, 2, 3], skipped(startup_race)],
    ok.

teardown() ->
    [stop_peer(P) || P <- tuple_to_list(peers()), P =/= undefined],
    persistent_term:erase(?MODULE),
    _ = file:del_dir_r(?DIR),
    ok.

start_node(N) ->
    Name = name_of(N),
    {ok, Peer, _Node} = peer:start(#{
        name => Name,
        connection => standard_io,
        args => [
            "-setcookie",
            cookie(),
            "-kernel",
            "prevent_overlapping_partitions",
            "false",
            "-pa"
            | code:get_path()
        ]
    }),
    set_peer(N, Peer),
    ok = call(N, application, load, [harness]),
    ok = call(N, application, set_env, [mnesia, dir, ?DIR ++ "/" ++ Name]),
    ok = call(N, application, set_env, [harness, peers, [name_of(O) || O <- [1, 2, 3], O =/= N]]),
    ok = call(N, application, set_env, [harness, default_provider, fake]),
    {ok, _} = call(N, application, ensure_all_started, [harness]),
    ok.

cut(A, B) ->
    NA = node_of(A),
    NB = node_of(B),
    call(A, erlang, set_cookie, [NB, nope_a]),
    call(B, erlang, set_cookie, [NA, nope_b]),
    call(A, erlang, disconnect_node, [NB]).

wait_split(Groups) ->
    Expected = [{G, lists:sort([node_of(N) || N <- G])} || G <- Groups],
    try
        wait_until(fun() ->
            lists:all(
                fun({G, Nodes}) -> lists:all(fun(N) -> running(N) =:= Nodes end, G) end, Expected
            )
        end)
    catch
        error:timeout -> {not_split, [{N, running(N)} || N <- up()]}
    end.

wait_merged(Ns) ->
    All = lists:sort([node_of(N) || N <- Ns]),
    try
        wait_until(fun() -> lists:all(fun(N) -> running(N) =:= All andalso loaded(N) end, Ns) end)
    catch
        error:timeout -> {not_merged, [{N, running(N), loaded(N)} || N <- Ns]}
    end.

loaded(N) ->
    is_atom(try_call(N, mnesia, table_info, [conversation, where_to_read])) andalso
        try_call(N, mnesia, table_info, [conversation, where_to_read]) =/= nowhere.

running(N) ->
    case try_call(N, mnesia, system_info, [running_db_nodes]) of
        Nodes when is_list(Nodes) -> lists:sort(Nodes);
        Other -> Other
    end.

up() -> [N || N <- [1, 2, 3], peer_of(N) =/= undefined].

cookie() -> maps:get(cookie, persistent_term:get(?MODULE)).
log_file() -> maps:get(log, persistent_term:get(?MODULE)).
peers() -> maps:get(peers, persistent_term:get(?MODULE)).
name_of(N) -> element(N, maps:get(names, persistent_term:get(?MODULE))).
peer_of(N) -> element(N, peers()).

node_of(N) ->
    {ok, Host} = inet:gethostname(),
    list_to_atom(name_of(N) ++ "@" ++ Host).

set_peer(N, Peer) ->
    T = persistent_term:get(?MODULE),
    persistent_term:put(?MODULE, T#{peers := setelement(N, peers(), Peer)}).

stop_peer(P) ->
    try
        peer:stop(P)
    catch
        _:_ -> ok
    end.

call(N, M, F, A) -> peer:call(peer_of(N), M, F, A).

try_call(N, M, F, A) ->
    try
        call(N, M, F, A)
    catch
        C:R -> {C, R}
    end.

wait_until(Done) -> wait_until(Done, 50).

wait_until(_Done, 0) ->
    error(timeout);
wait_until(Done, Tries) ->
    case Done() of
        true ->
            ok;
        false ->
            timer:sleep(100),
            wait_until(Done, Tries - 1)
    end.

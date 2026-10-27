-module(prop_cluster).
-include_lib("proper/include/proper.hrl").

-compile([export_all, nowarn_export_all]).

-define(DIR, "./_build/test/data").
-define(META, #{provider => fake, model => <<"m">>, instructions => <<"i">>}).

-export([setup/0, teardown/0]).

prop_cluster() ->
    ?FORALL(
        Cmds,
        commands(?MODULE),
        begin
            setup(),
            {History, State, Result} =
                try
                    run_commands(?MODULE, Cmds)
                after
                    teardown()
                end,
            ?WHENFAIL(
                io:format("History: ~p~nState: ~p~nResult: ~p~n", [History, State, Result]),
                aggregate(outcomes(Cmds, History), Result =:= ok)
            )
        end
    ).
start_peer(Cookie) ->
    Name = peer:random_name(),

    {ok, Peer, _Node} = peer:start_link(#{
        name => Name,
        connection => standard_io,
        %% global reads prevent_overlapping_partitions once at boot, so set_env is too late.
        %% Left on, cutting 1-2 before 2-3 makes node 1 drop 3 as well.
        args => [
            "-setcookie",
            Cookie,
            "-kernel",
            "prevent_overlapping_partitions",
            "false",
            "-pa"
            | code:get_path()
        ]
    }),
    ok = peer:call(Peer, application, set_env, [mnesia, dir, ?DIR ++ "/" ++ Name]),
    {Name, Peer}.

setup() ->
    _ = file:del_dir_r(?DIR),
    ok = file:make_dir(?DIR),
    Cookie = "prop_" ++ integer_to_list(erlang:unique_integer([positive])),
    Peers = [start_peer(Cookie) || _ <- lists:seq(1, 3)],
    join_in_order(Peers, []),
    persistent_term:put(peers, list_to_tuple([P || {_, P} <- Peers])).

teardown() ->
    [stop_peer(P) || P <- tuple_to_list(persistent_term:get(peers))],
    persistent_term:erase(peers),
    _ = file:del_dir_r(?DIR),
    ok.

join_in_order([], _Before) ->
    ok;
join_in_order([{Name, Peer} | Rest], Before) ->
    ok = peer:call(Peer, application, set_env, [harness, peers, Before]),
    ok = peer:call(Peer, mnesia, start, []),
    ok = peer:call(Peer, harness_app, setup_mnesia, []),
    ok = peer:call(Peer, conversation, wait_for_tables, []),
    {ok, _} = peer:call(Peer, healer, start, []),
    join_in_order(Rest, Before ++ [Name]).

on(N, F, Args) ->
    Peer = element(N, persistent_term:get(peers)),
    peer:call(Peer, conversation, F, Args).

initial_state() -> #{split => none, convs => #{}}.

command(#{convs := Convs}) when map_size(Convs) =:= 0 ->
    {call, ?MODULE, on, [node_idx(), create, [id(), ?META, entries()]]};
command(#{split := Split, convs := Convs}) ->
    oneof([
        case Split of
            none -> {call, ?MODULE, partition, [node_idx()]};
            _ -> {call, ?MODULE, heal, [Split]}
        end,
        {call, ?MODULE, on, [node_idx(), create, [id(), ?META, entries()]]},
        {call, ?MODULE, on, [node_idx(), load, [id_from(Convs)]]},
        {call, ?MODULE, on, [node_idx(), claim, [id_from(Convs)]]},
        ?LET(
            Id,
            id_from(Convs),
            {call, ?MODULE, on, [
                node_for(Convs, Id), append, [Id, epoch_for(Convs, Id), entries()]
            ]}
        ),
        ?LET(
            Id,
            id_from(Convs),
            {call, ?MODULE, on, [node_for(Convs, Id), release, [Id, epoch_for(Convs, Id)]]}
        )
    ]).

node_idx() -> choose(1, 3).
node_for(Convs, Id) ->
    case Convs of
        #{Id := #{owner := N}} when is_integer(N) ->
            frequency([{1, node_idx()}, {3, N}]);
        _ ->
            node_idx()
    end.

entries() -> list({user, utf8()}).
id() -> elements([<<"a">>, <<"b">>, <<"c">>]).
id_from(Convs) -> frequency([{1, id()}, {3, elements(maps:keys(Convs))}]).
epoch_for(Convs, Id) ->
    case Convs of
        #{Id := #{epoch := N}} -> frequency([{3, N}, {1, elements(lists:seq(1, N + 1))}]);
        _ -> 1
    end.

%%% Model: #{split => N | none, convs => #{Id => #{entries, epoch, owner => N | none}}}

%% What the real call should return, given the model before it.
expect(#{convs := Convs}, {call, ?MODULE, on, [_N, create, [Id, _, Entries]]}) ->
    case Convs of
        #{Id := _} -> {error, id_taken};
        _ -> {ok, {length(Entries) + 1, 1}}
    end;
expect(#{convs := Convs}, {call, ?MODULE, on, [_N, claim, [Id]]}) ->
    case Convs of
        #{Id := #{epoch := E}} -> {ok, E + 1};
        _ -> {error, not_found}
    end;
expect(#{convs := Convs}, {call, ?MODULE, on, [N, append, [Id, Epoch, New]]}) ->
    case Convs of
        #{Id := #{epoch := Epoch, owner := N, entries := Es}} ->
            {ok, length(Es) + length(New) + 1};
        #{Id := _} ->
            {error, fenced};
        _ ->
            {error, not_found}
    end;
expect(#{convs := Convs}, {call, ?MODULE, on, [N, release, [Id, Epoch]]}) ->
    case Convs of
        #{Id := #{epoch := Epoch, owner := N}} -> {ok, Epoch};
        #{Id := _} -> {error, not_owner};
        _ -> {error, not_found}
    end.
next_state(#{split := N} = Model, _Res, {call, ?MODULE, on, [N, _, _]}) ->
    Model;
next_state(Model, _Res, {call, ?MODULE, partition, [N]}) ->
    Model#{split => N};
next_state(Model, _Res, {call, ?MODULE, heal, [_]}) ->
    Model#{split => none};
next_state(Model, _Res, {call, ?MODULE, on, [_, load, _]}) ->
    Model;
next_state(Model, _Res, Call) ->
    case expect(Model, Call) of
        {ok, _} -> Model#{convs := apply_call(maps:get(convs, Model), Call)};
        {error, _} -> Model
    end.

apply_call(Convs, {call, ?MODULE, on, [N, create, [Id, _, Entries]]}) ->
    Convs#{Id => #{entries => Entries, epoch => 1, owner => N}};
apply_call(Convs, {call, ?MODULE, on, [N, claim, [Id]]}) ->
    #{Id := #{epoch := E} = C} = Convs,
    Convs#{Id := C#{epoch := E + 1, owner := N}};
apply_call(Convs, {call, ?MODULE, on, [_, append, [Id, _, New]]}) ->
    #{Id := #{entries := Es} = C} = Convs,
    Convs#{Id := C#{entries := Es ++ New}};
apply_call(Convs, {call, ?MODULE, on, [_, release, [Id, _]]}) ->
    #{Id := C} = Convs,
    Convs#{Id := C#{owner := none}}.

%% One split at a time: the model only tracks one cut-off node.
precondition(#{split := Split}, {call, ?MODULE, partition, _}) -> Split =:= none;
precondition(#{split := Split}, {call, ?MODULE, heal, [N]}) -> Split =:= N;
precondition(_Model, _Call) -> true.

%% The cut-off node must never report success. Usually it says no_majority,
%% but while it's still digesting the split it can say no_exists instead.
postcondition(#{split := N}, {call, ?MODULE, on, [N, _, _]}, Res) ->
    case Res of
        {error, _} -> true;
        _ -> false
    end;
postcondition(#{convs := Convs}, {call, ?MODULE, on, [_, load, [Id]]}, Res) ->
    case {Convs, Res} of
        {#{Id := #{entries := Es}}, {ok, _, Loaded}} -> Loaded =:= Es;
        {#{Id := _}, _} -> false;
        _ -> Res =:= {error, not_found}
    end;
postcondition(_, {call, ?MODULE, heal, _}, Res) ->
    Res =:= ok;
postcondition(_, {call, ?MODULE, partition, _}, Res) ->
    Res =:= ok;
postcondition(Model, Call, Res) ->
    Res =:= expect(Model, Call).

outcomes(Cmds, History) ->
    [
        {F, outcome(Res)}
     || {{set, _, {call, ?MODULE, on, [_, F, _]}}, {_, Res}} <- lists:zip(Cmds, History, trim)
    ].

outcome({error, Reason}) -> Reason;
outcome(_) -> ok.

stop_peer(P) ->
    try
        peer:stop(P)
    catch
        _:_ -> ok
    end.

partition(N) ->
    Others = [1, 2, 3] -- [N],
    [cut(N, Other) || Other <- Others],
    %% mnesia hears about the disconnect asynchronously, on both sides.
    %% Until it does, the cut-off node still answers from its local copy.
    Majority = lists:sort([node_of(O) || O <- Others]),
    try
        wait_until(fun() -> running(N) =:= [node_of(N)] end),
        wait_until(fun() -> lists:all(fun(O) -> running(O) =:= Majority end, Others) end)
    catch
        error:timeout ->
            {not_split, [{running(I), peer_call(I, erlang, nodes, [])} || I <- [1, 2, 3]]}
    end.

%% Only the network heals. Merging mnesia back together is the app's job.
heal(N) ->
    [reconnect(N, Other) || Other <- [1, 2, 3] -- [N]],
    All = lists:sort([node_of(I) || I <- [1, 2, 3]]),
    try
        wait_until(fun() -> lists:all(fun(I) -> running(I) =:= All end, [1, 2, 3]) end),
        %% Rejoined isn't loaded: tables come over from the majority after.
        ok = peer_call(N, conversation, wait_for_tables, [])
    catch
        error:timeout -> {not_merged, [running(I) || I <- [1, 2, 3]]}
    end.

running(N) -> lists:sort(peer_call(N, mnesia, system_info, [running_db_nodes])).

cut(A, B) ->
    NA = node_of(A),
    NB = node_of(B),
    %% Different wrong cookies: if both sides said nope they'd agree, and the
    %% first auto-connect (mnesia, global, an rpc) would undo the split.
    peer_call(A, erlang, set_cookie, [NB, nope_a]),
    peer_call(B, erlang, set_cookie, [NA, nope_b]),
    peer_call(A, erlang, disconnect_node, [NB]).

reconnect(A, B) ->
    NA = node_of(A),
    NB = node_of(B),
    Cookie = peer_call(A, erlang, get_cookie, []),
    peer_call(A, erlang, set_cookie, [NB, Cookie]),
    peer_call(B, erlang, set_cookie, [NA, Cookie]),
    peer_call(A, net_kernel, connect_node, [NB]).

node_of(N) -> peer_call(N, erlang, node, []).

peer_call(N, M, F, A) ->
    peer:call(element(N, persistent_term:get(peers)), M, F, A).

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

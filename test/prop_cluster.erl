-module(prop_cluster).
-include_lib("proper/include/proper.hrl").

-compile([export_all, nowarn_export_all]).

-define(DIR, "./_build/test/data").
-define(META, #{provider => fake, model => <<"m">>, instructions => <<"i">>}).

-export([setup/0, teardown/0]).

prop_cluster() ->
    ?SETUP(
        fun() ->
            setup(),
            fun teardown/0
        end,
        ?FORALL(
            Cmds,
            commands(?MODULE),
            begin
                {atomic, ok} = peer:call(
                    element(1, persistent_term:get(peers)), mnesia, clear_table, [
                        conversation
                    ]
                ),
                {atomic, ok} = peer:call(
                    element(1, persistent_term:get(peers)), mnesia, clear_table, [
                        entry
                    ]
                ),
                {History, State, Result} = run_commands(?MODULE, Cmds),
                ?WHENFAIL(
                    io:format("History: ~p~nState: ~p~nResult: ~p~n", [History, State, Result]),
                    aggregate(outcomes(Cmds, History), Result =:= ok)
                )
            end
        )
    ).

start_peer(Cookie) ->
    Name = peer:random_name(),

    {ok, Peer, _Node} = peer:start_link(#{
        name => Name,
        connection => standard_io,
        args => ["-setcookie", Cookie, "-pa" | code:get_path()]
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
    join_in_order(Rest, Before ++ [Name]).

on(N, F, Args) ->
    Peer = element(N, persistent_term:get(peers)),
    peer:call(Peer, conversation, F, Args).

initial_state() -> #{}.

command(Model) when map_size(Model) =:= 0 ->
    {call, ?MODULE, on, [node_idx(), create, [id(), ?META, entries()]]};
command(Model) ->
    oneof([
        {call, ?MODULE, on, [node_idx(), create, [id(), ?META, entries()]]},
        {call, ?MODULE, on, [node_idx(), load, [id_from(Model)]]},
        {call, ?MODULE, on, [node_idx(), claim, [id_from(Model)]]},
        ?LET(
            Id,
            id_from(Model),
            {call, ?MODULE, on, [
                node_for(Model, Id), append, [Id, epoch_for(Model, Id), entries()]
            ]}
        ),
        ?LET(
            Id,
            id_from(Model),
            {call, ?MODULE, on, [node_for(Model, Id), release, [Id, epoch_for(Model, Id)]]}
        )
    ]).

node_idx() -> choose(1, 3).
node_for(Model, Id) ->
    case Model of
        #{Id := #{owner := N}} when is_integer(N) ->
            frequency([{1, node_idx()}, {3, N}]);
        _ ->
            node_idx()
    end.

entries() -> list({user, utf8()}).
id() -> elements([<<"a">>, <<"b">>, <<"c">>]).
id_from(Model) -> frequency([{1, id()}, {3, elements(maps:keys(Model))}]).
epoch_for(Model, Id) ->
    case Model of
        #{Id := #{epoch := N}} -> frequency([{3, N}, {1, elements(lists:seq(1, N + 1))}]);
        _ -> 1
    end.

%%% Model: #{Id => #{entries, epoch, owner => N | none}}

%% What the real call should return, given the model before it.
expect(Model, {call, ?MODULE, on, [_N, create, [Id, _, Entries]]}) ->
    case Model of
        #{Id := _} -> {error, id_taken};
        _ -> {ok, {length(Entries) + 1, 1}}
    end;
expect(Model, {call, ?MODULE, on, [_N, claim, [Id]]}) ->
    case Model of
        #{Id := #{epoch := E}} -> {ok, E + 1};
        _ -> {error, not_found}
    end;
expect(Model, {call, ?MODULE, on, [N, append, [Id, Epoch, New]]}) ->
    case Model of
        #{Id := #{epoch := Epoch, owner := N, entries := Es}} ->
            {ok, length(Es) + length(New) + 1};
        #{Id := _} ->
            {error, fenced};
        _ ->
            {error, not_found}
    end;
expect(Model, {call, ?MODULE, on, [N, release, [Id, Epoch]]}) ->
    case Model of
        #{Id := #{epoch := Epoch, owner := N}} -> {ok, Epoch};
        #{Id := _} -> {error, not_owner};
        _ -> {error, not_found}
    end.

next_state(Model, _Res, {call, ?MODULE, on, [_, load, _]}) ->
    Model;
next_state(Model, _Res, Call) ->
    case expect(Model, Call) of
        {ok, _} -> apply_call(Model, Call);
        {error, _} -> Model
    end.

apply_call(Model, {call, ?MODULE, on, [N, create, [Id, _, Entries]]}) ->
    Model#{Id => #{entries => Entries, epoch => 1, owner => N}};
apply_call(Model, {call, ?MODULE, on, [N, claim, [Id]]}) ->
    #{Id := #{epoch := E} = C} = Model,
    Model#{Id := C#{epoch := E + 1, owner := N}};
apply_call(Model, {call, ?MODULE, on, [_, append, [Id, _, New]]}) ->
    #{Id := #{entries := Es} = C} = Model,
    Model#{Id := C#{entries := Es ++ New}};
apply_call(Model, {call, ?MODULE, on, [_, release, [Id, _]]}) ->
    #{Id := C} = Model,
    Model#{Id := C#{owner := none}}.

precondition(_Model, _Call) -> true.

postcondition(Model, {call, ?MODULE, on, [_, load, [Id]]}, Res) ->
    case {Model, Res} of
        {#{Id := #{entries := Es}}, {ok, _, Loaded}} -> Loaded =:= Es;
        {#{Id := _}, _} -> false;
        _ -> Res =:= {error, not_found}
    end;
postcondition(Model, Call, Res) ->
    Res =:= expect(Model, Call).

outcomes(Cmds, History) ->
    [
        {F, outcome(Res)}
     || {{set, _, {call, ?MODULE, on, [_, F, _]}}, {_, Res}} <- lists:zip(Cmds, History)
    ].

outcome({error, Reason}) -> Reason;
outcome(_) -> ok.

stop_peer(P) ->
    try
        peer:stop(P)
    catch
        _:_ -> ok
    end.

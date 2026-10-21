-module(prop_conversation).
-include_lib("proper/include/proper.hrl").

-compile([export_all, nowarn_export_all]).

-define(DIR, "_build/test/mnesia_prop").
-define(META, #{provider => fake, model => <<"m">>, instructions => <<"i">>}).

prop_conversation() ->
    ?SETUP(
        fun() ->
            setup(),
            fun teardown/0
        end,
        ?FORALL(
            Cmds,
            commands(?MODULE),
            begin
                {atomic, ok} = mnesia:clear_table(conversation),
                {atomic, ok} = mnesia:clear_table(entry),
                {History, State, Result} = run_commands(?MODULE, Cmds),
                ?WHENFAIL(
                    io:format("History: ~p~nState: ~p~nResult: ~p~n", [History, State, Result]),
                    aggregate(outcomes(Cmds, History), Result =:= ok)
                )
            end
        )
    ).

prop_conversation_par() ->
    ?SETUP(
        fun() ->
            setup(),
            fun teardown/0
        end,
        ?FORALL(
            Cmds,
            parallel_commands(?MODULE),
            begin
                {atomic, ok} = mnesia:clear_table(conversation),
                {atomic, ok} = mnesia:clear_table(entry),
                {Seq, Par, Result} = run_parallel_commands(?MODULE, Cmds),
                ?WHENFAIL(
                    io:format("Seq: ~p~nPar: ~p~nResult: ~p~n", [Seq, Par, Result]),
                    aggregate(par_outcomes(Cmds, Seq, Par), Result =:= ok)
                )
            end
        )
    ).

initial_state() -> #{}.

%% What the real call should return, given the model before it.
expect(Model, {call, conversation, create, [Id, _, Entries]}) ->
    case Model of
        #{Id := _} -> {error, id_taken};
        _ -> {ok, {length(Entries) + 1, 1}}
    end;
expect(Model, {call, conversation, claim, [Id]}) ->
    case Model of
        #{Id := #{epoch := E}} -> {ok, E + 1};
        _ -> {error, not_found}
    end;
expect(Model, {call, conversation, append, [Id, Epoch, New]}) ->
    case Model of
        #{Id := #{epoch := Epoch, owned := true, entries := Es}} ->
            {ok, length(Es) + length(New) + 1};
        #{Id := _} ->
            {error, fenced};
        _ ->
            {error, not_found}
    end;
expect(Model, {call, conversation, release, [Id, Epoch]}) ->
    case Model of
        #{Id := #{epoch := Epoch, owned := true}} -> {ok, Epoch};
        #{Id := _} -> {error, not_owner};
        _ -> {error, not_found}
    end.

next_state(Model, _Res, {call, conversation, load, _}) ->
    Model;
next_state(Model, _Res, Call) ->
    case expect(Model, Call) of
        {ok, _} -> apply_call(Model, Call);
        {error, _} -> Model
    end.

apply_call(Model, {call, conversation, create, [Id, _, Entries]}) ->
    Model#{Id => #{entries => Entries, epoch => 1, owned => true}};
apply_call(Model, {call, conversation, claim, [Id]}) ->
    #{Id := #{epoch := E} = C} = Model,
    Model#{Id := C#{epoch := E + 1, owned := true}};
apply_call(Model, {call, conversation, append, [Id, _, New]}) ->
    #{Id := #{entries := Es} = C} = Model,
    Model#{Id := C#{entries := Es ++ New}};
apply_call(Model, {call, conversation, release, [Id, _]}) ->
    #{Id := C} = Model,
    Model#{Id := C#{owned := false}}.

precondition(_Model, _Call) -> true.

postcondition(Model, {call, conversation, load, [Id]}, Res) ->
    case {Model, Res} of
        {#{Id := #{entries := Es}}, {ok, _, Loaded}} -> Loaded =:= Es;
        {#{Id := _}, _} -> false;
        _ -> Res =:= {error, not_found}
    end;
postcondition(Model, Call, Res) ->
    Res =:= expect(Model, Call).

%%% Generators

command(Model) when map_size(Model) =:= 0 ->
    {call, conversation, create, [id(), ?META, entries()]};
command(Model) ->
    oneof([
        {call, conversation, create, [id(), ?META, entries()]},
        {call, conversation, load, [id()]},
        {call, conversation, claim, [id_from(Model)]},
        ?LET(
            Id, id_from(Model), {call, conversation, append, [Id, epoch_for(Model, Id), entries()]}
        ),
        ?LET(Id, id_from(Model), {call, conversation, release, [Id, epoch_for(Model, Id)]})
    ]).

id() -> elements([<<"a">>, <<"b">>, <<"c">>]).
id_from(Model) -> frequency([{1, id()}, {3, elements(maps:keys(Model))}]).
epoch_for(Model, Id) ->
    case Model of
        #{Id := #{epoch := N}} -> frequency([{3, N}, {1, elements(lists:seq(1, N + 1))}]);
        _ -> 1
    end.

entries() -> list({user, utf8()}).

outcomes(Cmds, History) ->
    [
        {F, outcome(Res)}
     || {{set, _, {call, conversation, F, _}}, {_, Res}} <- lists:zip(Cmds, History)
    ].

outcome({error, Reason}) -> Reason;
outcome(_) -> ok.

par_outcomes({SeqCmds, _}, Seq, Par) ->
    outcomes(SeqCmds, Seq) ++
        [{F, outcome(Res)} || Branch <- Par, {{set, _, {call, conversation, F, _}}, Res} <- Branch].

%%%setup and teardown

setup() ->
    ok = application:set_env(mnesia, dir, ?DIR),
    _ = mnesia:create_schema([node()]),
    ok = mnesia:start(),
    ok = conversation:create_tables(),
    ok = conversation:wait_for_tables().

teardown() ->
    stopped = mnesia:stop(),
    ok = mnesia:delete_schema([node()]),
    _ = file:del_dir_r(?DIR),
    ok.

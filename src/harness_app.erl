%%%-------------------------------------------------------------------
%% @doc harness public API
%% @end
%%%-------------------------------------------------------------------

-module(harness_app).

-behaviour(application).

-export([start/2, stop/1]).

-ifdef(TEST).
-export([setup_mnesia/0]).
-endif.

start(_StartType, _StartArgs) ->
    ok = setup_mnesia(),
    ok = conversation:wait_for_tables(),
    harness_sup:start_link().

stop(_State) ->
    ok.

%% internal functions
setup_mnesia() ->
    case [P || P <- peers(), net_adm:ping(P) =:= pong] of
        [] ->
            ok = disc_schema(),
            conversation:create_tables();
        Up ->
            join(Up)
    end.

peers() ->
    {ok, Host} = inet:gethostname(),
    Names = application:get_env(harness, peers, ["a", "b", "c"]),
    [list_to_atom(N ++ "@" ++ Host) || N <- Names] -- [node()].

join(Up) ->
    {ok, _} = mnesia:change_config(extra_db_nodes, Up),
    ok = disc_schema(),
    lists:foreach(fun add_copy/1, [entry, conversation]).

add_copy(Table) ->
    case mnesia:add_table_copy(Table, node(), disc_copies) of
        {atomic, ok} -> ok;
        {aborted, {already_exists, Table, _}} -> ok
    end.

disc_schema() ->
    case mnesia:change_table_copy_type(schema, node(), disc_copies) of
        {atomic, ok} -> ok;
        {aborted, {already_exists, schema, _, disc_copies}} -> ok;
        Other -> {error, Other}
    end.

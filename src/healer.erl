-module(healer).
-behaviour(gen_server).
-export([init/1, start_link/0, start/0, handle_cast/2, handle_info/2, handle_call/3]).

%% When a split heals, mnesia sees both sides have been running apart and
%% refuses to merge them. Tables with majority => true never commit on the
%% minority side, so its copy is safe to throw away: the minority restarts
%% mnesia and reloads from the majority.

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Unlinked, for test nodes that have no supervisor.
start() -> gen_server:start({local, ?MODULE}, ?MODULE, [], []).

init(_) ->
    {ok, _} = mnesia:subscribe(system),
    {ok, #{}}.

handle_info({mnesia_system_event, {inconsistent_database, _Context, _Node}}, State) ->
    Running = mnesia:system_info(running_db_nodes),
    All = mnesia:system_info(db_nodes),
    case length(Running) * 2 =< length(All) of
        true -> rejoin([N || N <- nodes(), lists:member(N, All)]);
        false -> ok
    end,
    {noreply, State};
handle_info(_, State) ->
    {noreply, State}.

rejoin([]) ->
    ok;
rejoin(Majority) ->
    logger:warning("minority after split, reloading from ~p", [Majority]),
    ok = mnesia:set_master_nodes(Majority),
    stopped = mnesia:stop(),
    ok = mnesia:start(),
    ok = conversation:wait_for_tables(),
    ok = mnesia:set_master_nodes([]),
    %% A restart drops every subscription to mnesia events.
    {ok, _} = mnesia:subscribe(system),
    gen_server:cast(reviver, resubscribe).

handle_cast(_, State) -> {noreply, State}.

handle_call(_, _, State) -> {reply, ok, State}.

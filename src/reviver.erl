-module(reviver).
-behaviour(gen_server).
-export([init/1, start_link/0, handle_cast/2, handle_info/2, handle_call/3]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

init(_) ->
    % get notifications if nodes die
    {ok, _} = mnesia:subscribe(system),
    lists:foreach(fun revive/1, [
        Id
     || {Id, Owner} <- conversation:held(), not lists:member(Owner, nodes())
    ]),
    {ok, #{}}.

handle_info({mnesia_system_event, {mnesia_down, Node}}, State) ->
    case hd(lists:sort([node() | mnesia:system_info(running_db_nodes)])) =:= node() of
        true -> [revive(Id) || {Id, Owner} <- conversation:held(), Owner =:= Node];
        false -> ok
    end,
    {noreply, State};
handle_info({retry, Id}, State) ->
    revive(Id),
    {noreply, State};
handle_info(_, State) ->
    {noreply, State}.

revive(Id) ->
    case agent_sup:start_agent(#{conv_id => Id, revive => true}) of
        {ok, _} ->
            ok;
        {error, {already_started, Pid}} ->
            case lists:member(node(Pid), mnesia:system_info(running_db_nodes)) of
                true -> ok;
                _ -> erlang:send_after(500, self(), {retry, Id})
            end;
        {error, Reason} ->
            logger:warning("could not revive ~ts: ~p", [Id, Reason])
    end.

%% mnesia restarted under us (see healer).
handle_cast(resubscribe, State) ->
    {ok, _} = mnesia:subscribe(system),
    {noreply, State};
handle_cast(_, State) ->
    {noreply, State}.

handle_call(_, _, State) -> {reply, ok, State}.

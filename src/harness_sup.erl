%%%-------------------------------------------------------------------
%% @doc harness top level supervisor.
%% @end
%%%-------------------------------------------------------------------

-module(harness_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

-define(SERVER, ?MODULE).

start_link() ->
  supervisor:start_link({local, ?SERVER}, ?MODULE, []).

%% sup_flags() = #{strategy => strategy(),         % optional
%%                 intensity => non_neg_integer(), % optional
%%                 period => pos_integer()}        % optional
%% child_spec() = #{id => child_id(),       % mandatory
%%                  start => mfargs(),      % mandatory
%%                  restart => restart(),   % optional
%%                  shutdown => shutdown(), % optional
%%                  type => worker(),       % optional
%%                  modules => modules()}   % optional
init([]) ->
  SupFlags =
    #{strategy => one_for_all,
      intensity => 0,
      period => 1},
  ChildSpecs =
    [#{id => agent_sup,                         % Identifies this child to the supervisor.
       start =>
         {agent_sup,
          start_link, []},                  % Starts agent_sup:start_link().
       restart => permanent,                % Restarts agent_sup whenever it exits.
       shutdown => infinity,                % Gives agent_sup as long as it needs to stop its agents.
       type => supervisor,                  % Marks the child as a supervisor.
       modules => [agent_sup]}],            % Names the module implemented by this child.
  {ok, {SupFlags, ChildSpecs}}.

%% internal functions

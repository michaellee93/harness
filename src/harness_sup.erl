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
    [#{id => agent,                         % Identifies this child to the supervisor.
       start =>
         {agent,
          start_link,
          [#{instructions => <<"You are BLIMPY BLIMEY GUVNER">>}]},  % Starts agent:start_link(#{...}).
       restart => permanent,                % Restarts the agent whenever it exits.
       shutdown => 5000,                    % Allows five seconds for graceful shutdown.
       type => worker,                      % Marks the child as a worker process.
       modules => [agent]}],                % Names the module implemented by this child.
  {ok, {SupFlags, ChildSpecs}}.

%% internal functions

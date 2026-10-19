-module(agent_sup).

-behaviour(supervisor).

-export([start_link/0]).
-export([start_agent/1]).
-export([init/1]).

-define(SERVER, ?MODULE).

start_link() ->
  supervisor:start_link({local, ?SERVER}, ?MODULE, []).

start_agent(Opts) -> supervisor:start_child(?MODULE, [Opts]).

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
    #{strategy => simple_one_for_one,
      intensity => 5,
      period => 10},
  ChildSpecs =
    [#{id => agent,                         % Identifies this child to the supervisor.
       start =>{agent,start_link,[]},       % Starts agent:start_link(#{...}).
       restart => temporary,                % Never restarted; whoever is watching reopens the conversation.
       shutdown => 5000,                    % Allows five seconds for graceful shutdown.
       type => worker,                      % Marks the child as a worker process.
       modules => [agent]}],                % Names the module implemented by this child.
  {ok, {SupFlags, ChildSpecs}}.

%% internal functions

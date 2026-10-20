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
        #{
            strategy => simple_one_for_one,
            intensity => 5,
            period => 10
        },
    ChildSpecs =
        % Identifies this child to the supervisor.
        [
            #{
                id => agent,
                % Starts agent:start_link(#{...}).
                start => {agent, start_link, []},
                % Never restarted; whoever is watching reopens the conversation.
                restart => temporary,
                % Allows five seconds for graceful shutdown.
                shutdown => 5000,
                % Marks the child as a worker process.
                type => worker,
                % Names the module implemented by this child.
                modules => [agent]
            }
        ],
    {ok, {SupFlags, ChildSpecs}}.

%% internal functions

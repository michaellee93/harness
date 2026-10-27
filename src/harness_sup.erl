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
        % restart in order e.g. if 2 crashes restart in positions >= 2
        #{
            strategy => rest_for_one,
            intensity => 3,
            period => 5
        },
    ChildSpecs =
        % Identifies this child to the supervisor.
        [
            #{
                id => agent_sup,
                start =>
                    {agent_sup,
                        % Starts agent_sup:start_link().
                        start_link, []},
                % Restarts agent_sup whenever it exits.
                restart => permanent,
                % Gives agent_sup as long as it needs to stop its agents.
                shutdown => infinity,
                % Marks the child as a supervisor.
                type => supervisor,
                % Names the module implemented by this child.
                modules => [agent_sup]
            },

            % Identifies this child to the supervisor.
            #{
                id => healer,
                % Starts healer:start_link().
                start => {healer, start_link, []},
                % Restarts healer whenever it exits.
                restart => permanent,
                % 5 seconds to shutdown
                shutdown => 5000,
                % Marks the child as a worker (gen_server).
                type => worker,
                modules => [healer]
            },

            % Identifies this child to the supervisor.
            #{
                id => reviver,
                % Starts reviver:start_link().
                start => {reviver, start_link, []},
                % Restarts reviver whenever it exits.
                restart => permanent,
                % 5 seconds to shutdown
                shutdown => 5000,
                % Marks the child as a worker (gen_server).
                type => worker,
                modules => [reviver]
            }
        ],
    {ok, {SupFlags, ChildSpecs}}.

%% internal functions

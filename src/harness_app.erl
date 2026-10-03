%%%-------------------------------------------------------------------
%% @doc harness public API
%% @end
%%%-------------------------------------------------------------------

-module(harness_app).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    harness_sup:start_link().

stop(_State) ->
    ok.

%% internal functions

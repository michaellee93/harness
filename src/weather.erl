-module(weather).

-export([tool/0, get_weather/1]).

-define(WEATHER_TOOL, #{
    type => <<"function">>,
    name => <<"get_weather">>,
    description => <<"Get the current weather">>,
    parameters =>
        #{
            type => <<"object">>,
            properties => #{city => #{type => <<"string">>}},
            required => [<<"city">>],
            additionalProperties => false
        },
    strict => true
}).

tool() ->
    ?WEATHER_TOOL.

get_weather(City) when is_binary(City) ->
    Location = uri_string:quote(unicode:characters_to_list(City)),
    Url = "https://wttr.in/" ++ Location ++ "?format=3",
    case httpc:request(get, {Url, []}, [{timeout, 10000}], [{body_format, binary}]) of
        {ok, {{_Version, 200, _Reason}, _Headers, Body}} ->
            Body;
        {ok, {{_Version, Status, _Reason}, _Headers, Body}} ->
            iolist_to_binary(io_lib:format("Weather service returned HTTP ~B: ~s", [Status, Body]));
        {error, Reason} ->
            iolist_to_binary(io_lib:format("Weather request failed: ~p", [Reason]))
    end.

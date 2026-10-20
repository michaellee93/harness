-module(computer).

-export([tool/0, bash/2]).

tool() ->
    [
        #{
            type => <<"function">>,
            name => <<"bash">>,
            description => <<"Run a bash command on the computer">>,
            parameters =>
                #{
                    type => <<"object">>,
                    properties => #{command => #{type => <<"string">>}},
                    required => [<<"command">>],
                    additionalProperties => false
                },
            strict => true
        }
    ].

bash(Command, OnCleanup) when is_binary(Command) ->
    Port =
        open_port(
            {spawn_executable, os:find_executable("unshare")},
            [
                binary,
                exit_status,
                use_stdio,
                stderr_to_stdout,
                {args, [
                    "--user",
                    "--map-current-user",
                    "--pid",
                    "--fork",
                    "--kill-child",
                    "bash",
                    "-c",
                    unicode:characters_to_list(Command)
                ]}
            ]
        ),
    {os_pid, OsPid} = erlang:port_info(Port, os_pid),
    OnCleanup(fun() -> os:cmd("kill -9 " ++ integer_to_list(OsPid)) end),
    collect_output(Port, []).

collect_output(Port, Chunks) ->
    receive
        {Port, {data, Data}} ->
            collect_output(Port, [Data | Chunks]);
        {Port, {exit_status, Status}} ->
            Output = iolist_to_binary(lists:reverse(Chunks)),
            iolist_to_binary(io_lib:format("Exit status: ~B~n~s", [Status, Output]))
    end.

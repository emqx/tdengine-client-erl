-module(tdengine_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

%% keep in sync with `tdengine` module
-record(state, {url, username, password, token, pool, ssl_opts}).

all() ->
    [t_redact_ssl_password, t_pool_stop, t_pool_kill, t_invalid_host].

init_per_suite(TCConfig) ->
    {ok, Apps} = application:ensure_all_started(tdengine),
    [{apps, Apps} | TCConfig].

end_per_suite(TCConfig) ->
    Apps = ?config(apps, TCConfig),
    lists:foreach(fun application:stop/1, lists:reverse(Apps)),
    ok.

t_pool_stop(_Config) ->
    check_cleanup(fun tdengine:stop/1).

t_pool_kill(_Config) ->
    check_cleanup(fun(Client) -> exit(Client, kill) end).

check_cleanup(Stop) ->
    Name = make_ref(),
    {ok, Client} = tdengine:start_link([{pool, Name}]),
    unlink(Client),
    {ok, Other} = tdengine:start_link([{pool, Name}]),
    try
        Pool = hackney_pool:find_pool({Name, Client}),
        OtherPool = hackney_pool:find_pool({Name, Other}),
        ?assert(is_pid(Pool)),
        ?assert(is_pid(OtherPool)),
        Stop(Client),
        await_cleanup(Name, Client, 100),
        ?assertNot(is_process_alive(Pool)),
        ?assertEqual(OtherPool, hackney_pool:find_pool({Name, Other})),
        ?assert(is_process_alive(OtherPool))
    after
        tdengine:stop(Other)
    end.

await_cleanup(Name, Client, N) ->
    case hackney_pool:find_pool({Name, Client}) of
        undefined -> ok;
        _ when N > 0 ->
            timer:sleep(10),
            await_cleanup(Name, Client, N - 1);
        Pool -> ct:fail({pool_still_registered, Pool})
    end.

t_invalid_host(_Config) ->
    Name = make_ref(),
    ?assertMatch({error, _}, gen_server:start(tdengine, [[{pool, Name}, {host, invalid}]], [])),
    ?assertEqual([], ets:match_object(hackney_pool, {{Name, '_'}, '_'})).

t_redact_ssl_password(_TCConfig) ->
    {ok, Pid} = tdengine:start_link([{ssl_opts, [{password, <<"secret">>}]}]),
    {status, Pid, {module, _GenServer}, Items} = sys:get_status(Pid),
    tdengine:stop(Pid),
    ct:pal("~p", [Items]),
    [#state{ssl_opts = SSLOpts}] = [State
                                    || Items0 <- Items,
                                       is_list(Items0),
                                       {data, Items1} <- Items0,
                                       is_list(Items1),
                                       {"State", State} <- Items1
                                   ],
    ?assertMatch(<<"******">>, proplists:get_value(password, SSLOpts)),
    ok.

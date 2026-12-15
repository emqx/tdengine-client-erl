-module(tdengine).

-behaviour(gen_server).

%% API.
-export([ start_link/0
        , start_link/1
        , stop/1
        ]).

-export ([ insert/3
         , insert/4
         ]).

-export([init_pool/1, watch_pool/2]).

%% gen_server.
-export([ init/1
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , terminate/2
        , code_change/3
        , format_status/1
        ]).

-record(state, {url, username, password, token, pool, ssl_opts}).

%% API.
-spec start_link() -> {ok, pid()}.
start_link() ->
    start_link([]).

start_link(Opts) ->
    gen_server:start_link(?MODULE, [Opts], []).

stop(Pid) ->
    gen_server:stop(Pid).

insert(Pid, SQL, QueryOpts) ->
    insert(Pid, SQL, QueryOpts, infinity).

insert(Pid, SQL, QueryOpts, CallTimeout) ->
    gen_server:call(Pid, {insert, SQL, QueryOpts}, CallTimeout).

%% gen_server.
init([Opts]) ->
    %% hackney_pool impl. has bottlenck on pool
    %% worker selection (checkin/checkout) via single gen_server process. with
    %% many tdengine workers calling the pool process will easily build up a queue
    %% causing long blocking on the worker side that delays the handling of the
    %% caller.
    %% Here we have a connection pool per tdengine worker
    PoolName = {proplists:get_value(pool, Opts, default), self()},
    SSLOpts = proplists:get_value(ssl_opts, Opts, []),
    State = #state{url = make_url(Opts),
                   username = proplists:get_value(username, Opts, ""),
                   password = proplists:get_value(password, Opts, ""),
                   token = proplists:get_value(token, Opts, ""),
                   pool = PoolName,
                   ssl_opts = SSLOpts
                  },
    case proc_lib:start(?MODULE, init_pool, [PoolName]) of
        ok -> {ok, State};
        {error, Reason} -> {stop, Reason}
    end.

%% The unlinked owner monitors the client before starting its pool, so it
%% can finish cleanup even if the client dies during pool startup.
init_pool({_, Client} = PoolName) ->
    Ref = monitor(process, Client),
    ok = hackney_pool:start_pool(PoolName, [{max_connections, 4}]),
    proc_lib:init_ack(Client, ok),
    proc_lib:hibernate(?MODULE, watch_pool, [Ref, PoolName]).

watch_pool(Ref, PoolName) ->
    receive
        {'DOWN', Ref, process, _Client, _Reason} ->
            ok = hackney_pool:stop_pool(PoolName);
        _ ->
            proc_lib:hibernate(?MODULE, watch_pool, [Ref, PoolName])
    end.

handle_call({insert, SQL, QueryOpts}, _From, State) ->
    Error = undefined,
    Retries = 3,
    Reply = do_query(State, SQL, QueryOpts, Error, Retries),
    {reply, Reply, State};

handle_call(_Request, _From, State) ->
    {reply, ignored, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

format_status(#{state := State} = Status) ->
    SSLOpts = redact_ssl_opts(State#state.ssl_opts),
    Status#{state := State#state{password = <<"******">>, ssl_opts = SSLOpts}};
format_status(Status) ->
    Status.

redact_ssl_opts(SSLOpts0) ->
    lists:map(
      fun({password, _}) ->
              {password, <<"******">>};
         (X) ->
              X
      end,
      SSLOpts0
     ).

do_query(_State, _SQL, _QueryOpts, Error, 0) ->
    Error;
do_query(State, SQL, QueryOpts, _LastError, Retry) ->
    case do_query1(State, SQL, QueryOpts) of
        {error, _Reason} = Error ->
            do_query(State, SQL, QueryOpts, Error, Retry - 1);
        Reply ->
            Reply
    end.

do_query1(State, SQL, QueryOpts) ->
    #state{
       url = Url,
       username = Username,
       password = Password,
       token = Token,
       pool = Pool,
       ssl_opts = SSLOpts
    } = State,
    BaseUrl = maybe_append_dbname(Url, proplists:get_value(db_name, QueryOpts, <<"">>)),
    HasToken = not is_empty_str(Token),
    {Url1, Headers} = case HasToken of
        true ->
            {BaseUrl ++ "?token=" ++ str(Token), []};
        false ->
            BasicToken = base64:encode(<<Username/binary, ":", Password/binary>>),
            {BaseUrl, [{<<"Authorization">>, <<"Basic ", BasicToken/binary>>}]}
    end,
    Options = [{pool, Pool},
               {connect_timeout, 10000},
               {recv_timeout, 30000},
               {follow_redirect, true},
               {max_redirect, 5},
               {ssl_options, SSLOpts},
               with_body],
    case hackney:request(post, Url1, Headers, SQL, Options) of
        {ok, StatusCode, _Headers, ResponseBody}
          when StatusCode =:= 200 orelse StatusCode =:= 204 ->
            try
                jsx:decode(ResponseBody, [return_maps])
            of
                %% Compatible with TDengine 2.x returns
                #{<<"status">> := <<"succ">>} = ResponseMap ->
                    {ok, ResponseMap};
                %% Compatible with TDengine 3.x returns
                #{<<"code">> := 0} = ResponseMap ->
                    {ok, ResponseMap};
                ResponseMap ->
                    {error, ResponseMap}
            catch
                error:badarg ->
                    {error, {invalid_json, ResponseBody}}
            end;
        {ok, StatusCode, _Headers, <<>>} ->
            {error, format_error_msg(StatusCode)};
        {ok, StatusCode, _Headers, ResponseBody} ->
            {error, {StatusCode, ResponseBody}};
        {error, Reason} ->
            {error, Reason}
    end.

make_url(Opts) ->
    Host = case proplists:get_value(host, Opts, <<"127.0.0.1">>) of
        <<"http://", Host0/binary>> -> binary_to_list(Host0);
        <<"https://", Host0/binary>> -> binary_to_list(Host0);
        Host0 -> binary_to_list(Host0)
    end,
    Scheme = case proplists:get_value(https_enabled, Opts, false) of
                true -> "https://";
                false -> "http://"
            end,
    Port = case proplists:get_value(port, Opts, undefined) of
        undefined -> "";
        PortNum when is_integer(PortNum) -> ":" ++ integer_to_list(PortNum)
    end,
    Scheme ++ Host ++ Port ++ "/rest/sql".

maybe_append_dbname(URL, <<"">>) ->
    str(URL);
maybe_append_dbname(URL, DBName) ->
    str(URL) ++ "/" ++ str(DBName).

str(S) when is_binary(S) ->
    binary_to_list(S);
str(S) when is_list(S) ->
    S.

is_empty_str(undefined) ->
    true;
is_empty_str(S) when is_binary(S) ->
    S =:= <<>>;
is_empty_str(S) when is_list(S) ->
    S =:= [].

format_error_msg(StatusCode) ->
    %% ref: https://docs.tdengine.com/cloud/programming/client-libraries/rest-api/
    Msg = case StatusCode of
        400 -> <<"Parameter error">>;
        401 -> <<"Authentication failure">>;
        404 -> <<"Interface not found">>;
        500 -> <<"Internal error">>;
        503 -> <<"Insufficient system resources">>;
        _ -> <<"Unknown error">>
    end,
    {StatusCode, Msg}.

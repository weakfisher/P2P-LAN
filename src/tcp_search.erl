-module(tcp_search).

-export([buscar_tcp/2, receive_all/2, collect_tcp_responses/1, process_line/1]).

-define(TCP_PORT, 12345).

-include_lib("kernel/include/file.hrl").

%% buscar_tcp busca archivos que coincidan con un patrón en la carpeta local y en nodos conocidos.
%% 
%% 1. Valida si el patron es valido. Si no es valido, no realiza la busqueda. 
%% 2. Busca localmente
%% 3. Busca el archivo en nodos conocidos. 
%% 4. Recibe y procesa respuestas TCP durante 5 segundos.
%%
%% Parametro NodeId, ID binario del nodo local, usado en mensajes TCP.
%% Parametro Pattern, Patrón de búsqueda para archivos (puede incluir wildcard)
buscar_tcp(NodeId, Pattern) ->
  Self = self(),
  case utils:file_match(Pattern) of
    {error, terminar} ->
      ok;
    _ ->
      buscar_local(Pattern),
      buscar_red(NodeId, Pattern, Self),
      collect_tcp_responses(5000)
  end.

%% Funcion auxiliar de buscar_tcp. 
%% Busca localmente usando `utils:file_match/1` y muestra tamaño y nombre.
buscar_local(Pattern) ->
  case utils:file_match(Pattern) of
    [] ->
      io:format("No se encontraron archivos locales para el patron: ~s~n", [Pattern]);
    Files ->
      lists:foreach(fun(File) ->
        case file:read_file_info(filename:join("compartida", File)) of
          {ok, FileInfo} ->
            Size = FileInfo#file_info.size,
            io:format("Archivo local encontrado: ~s, tamanio: ~p bytes~n", [File, Size]);
          _ -> ok
        end
      end, Files)
  end.

%% Funcion auxiliar de buscar_tcp. 
%% Envía solicitudes TCP ("SEARCH_REQUEST") a nodos conocidos para buscar archivos remotos.
buscar_red(NodeId, Pattern, Self) ->
   lists:foreach(
    fun({_, #{<<"ip">> := IpBin}}) ->
      io:format("Buscando en nodo ~s con patron ~s~n", [IpBin, Pattern]),
      spawn(
        fun() ->
          case gen_tcp:connect(binary_to_list(IpBin), ?TCP_PORT, [binary, {active, false}]) of
            {ok, Socket} ->
              Msg = <<"SEARCH_REQUEST ", NodeId/binary, " ",
                       (list_to_binary(Pattern))/binary, "\n">>,
              gen_tcp:send(Socket, Msg),
              receive_all(Socket, Self),
              gen_tcp:close(Socket);
            {error, Reason} ->
              io:format("No se pudo conectar a ~s:~p - ~p~n", [IpBin, ?TCP_PORT, Reason])
          end
        end
      )
    end,
    utils:all_nodes()
  ).

%%collect_tcp_responses recibe y procesa mensajes TCP de respuesta 
%% a búsquedas durante un período dado.
%% Escucha mensajes `{search_response_tcp, Msg}` y procesa cada línea del mensaje
%% con `process_line/1`. El proceso continúa recibiendo mensajes hasta que
%% transcurre el tiempo `Timeout` en milisegundos sin recibir mensajes.
%% Paremetro Timeout, Tiempo en milisegundos para esperar respuestas TCP.
%% Devuelve ok al finalizar el período de espera.
collect_tcp_responses(Timeout) ->
  receive
    {search_response_tcp, Msg} ->
      MsgStr = binary_to_list(Msg),
      Lines = string:tokens(MsgStr, "\n"),
      lists:foreach(fun(Line) -> process_line(Line) end, Lines),
      collect_tcp_responses(Timeout)
  after Timeout ->
    io:format("Fin de recoleccion de respuestas por TCP.~n")
  end.

%% process_line procesa una línea recibida en respuesta a una búsqueda TCP.
%% Soporta líneas con formato:
%%   "SEARCH_RESPONSE <NodoID> <Archivo> <Tamaño>"
%% Imprime información del archivo encontrado o un mensaje de respuesta no reconocida.
%% Parametro Line, Línea de texto recibida.
%%Devuelve ok
process_line(Line) ->
case string:tokens(Line, " ") of
  ["SEARCH_RESPONSE", Id, File, SizeStr] ->
    io:format("Archivo ~s de nodo ~s, tamanio ~s bytes~n", [File, Id, SizeStr]);
  _ ->
    io:format("Respuesta no reconocida: ~s~n", [Line])
end.

%% receive_all recibe datos del socket TCP de forma continua hasta que ocurre un timeout o cierre.
%% Cada fragmento recibido se envía al proceso `Self` como mensaje `{search_response_tcp, Data}`.
%% Parametro Socket, Socket TCP del cual recibir datos.
%% Parametro Self, PID del proceso que recibirá los mensajes con los datos.
%% Devuelve ok cuando finaliza por timeout o cierre del socket.
receive_all(Socket, Self) ->
  case gen_tcp:recv(Socket, 0, 3000) of
    {ok, Data} ->
      Self ! {search_response_tcp, Data},
      receive_all(Socket, Self);
    {error, timeout} ->
      ok;
    {error, closed} ->
      ok
  end.

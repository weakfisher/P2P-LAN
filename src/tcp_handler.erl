-module(tcp_handler).

-export([tcp_loop/2, handle_tcp_request/2]).

-define(STATUS_FILE_NOT_FOUND, 112).
-define(STATUS_OPEN_FAILED, 113).
-define(STATUS_READ_FAILED, 114).
-define(STATUS_BAD_REQUEST, 115).

-include_lib("kernel/include/file.hrl").

%Modulo encargado de manejar conexiones TCP.

%% tcp_loop es el loop que maneja conexiones TCP entrantes.
%% - Acepta conexiones TCP entrantes en un socket dado.
%% - Para cada cliente conectado, inicia un proceso que maneja las solicitudes del cliente.
%% - Reintenta continuamente aceptar nuevas conexiones.
tcp_loop(TcpSocket,MyId) ->
  case gen_tcp:accept(TcpSocket) of
    {ok, ClientSocket} ->
      io:format("\r Cliente conectado para busqueda TCP~n"),
      spawn(fun() -> handle_tcp_request(ClientSocket,MyId) end),
      tcp_loop(TcpSocket,MyId);
    {error, closed} ->
      io:format("Cerrando Socket..~n"),
      ok; 
    {error, Reason} ->
      io:format("Error aceptando conexion: ~p~n", [Reason]),
      ok
  end.

%% handle_tcp_request maneja las solicitudes recibidas por un socket TCP.
%% - Procesa diferentes tipos de solicitudes:
%%   - "SEARCH_REQUEST": Busca archivos que coincidan con un patrón y responde con los resultados.
%%   - "DOWNLOAD_REQUEST": Envío del archivo solicitado al cliente.
%%   - Maneja errores como solicitudes no reconocidas o fallas en la lectura de archivos.
%% - Cierra el socket al finalizar el procesamiento.
handle_tcp_request(Socket,MyId) ->
  case gen_tcp:recv(Socket, 0,5000) of
    {ok, Data} ->
      Msg = lists:delete($\n, binary_to_list(Data)),
      Tokens = string:tokens(Msg, " "),
      case Tokens of
        ["SEARCH_REQUEST", NodoID, Pattern] ->
          io:format("Fue recibido un SEARCH_REQUEST de ~s: patron ~s~n", [NodoID, Pattern]),
          Files = utils:file_match(Pattern),
          lists:foreach(fun(File) ->
                           case file:read_file_info(filename:join("compartida", File)) of
                             {ok, FileInfo} ->
                               Size = FileInfo#file_info.size,
                               Response = io_lib:format("SEARCH_RESPONSE ~s ~s ~p~n", [MyId, File, Size]),
                               gen_tcp:send(Socket, list_to_binary(Response));
                             _ -> ok
                           end
                        end,
                        Files),
          gen_tcp:close(Socket);
        ["DOWNLOAD_REQUEST", FileName] ->
          try
            FileInfo = file_download:find_file(FileName),
            io:format("Se pidio un archivo: ~p~n", [FileName]),
            file_download:send_file(Socket, FileInfo)
          catch
            error:{file_not_found, Reason} ->
              handle_error(Socket, ?STATUS_FILE_NOT_FOUND, Reason);
            error:{open_failed, Reason} ->
              handle_error(Socket, ?STATUS_OPEN_FAILED, Reason);
            error:{read_failed, Reason} ->
              handle_error(Socket, ?STATUS_READ_FAILED, Reason)
          end;
        _ ->
          io:format("Solicitud no reconocida: ~s~n", [Msg]),
          handle_error(Socket, ?STATUS_BAD_REQUEST, "Bad request"),
          gen_tcp:close(Socket)
      end;
    {error, closed} ->
      io:format("Conexion cerrada por el cliente~n"),
      ok;
    {error, timeout} ->
      io:format("Tiempo de espera agotado~n"),
      ok
  end.

%% handle_error maneja errores enviando una respuesta y cerrando el socket.
handle_error(Socket, StatusCode, Reason) ->
  io:format("Error: ~p~n", [Reason]),
  send_error_response(Socket, StatusCode),
  gen_tcp:close(Socket).

%%send_error_response(ClientSocket, StatusCode) 
%% Envía un código de error como un byte a través del socket TCP al cliente.
%% El mensaje consiste en un único byte (`StatusCode`) codificado como entero sin signo.
%%
%% Parametro ClientSocket, Socket TCP del cliente al que se enviará el mensaje.
%% Parametro StatusCode, Código de estado (0–255) que representa el tipo de error.
%%
send_error_response(ClientSocket, StatusCode) ->
  gen_tcp:send(ClientSocket, <<StatusCode:8/big-unsigned-integer>>).

-module(file_download).

-export([download_tcp_name/2, send_file/2, receive_file/2, find_file/1,
         big_file/3, small_file/3, receive_small_file/3, receive_big_file/4, receive_chunks/5]).

-define(TCP_PORT, 12345).
-define(DEFAULT_CHUNK_SIZE, 1048576).
-define(FOUR_MB, 4 * 1024 * 1024).
-define(STATUS_OK, 101).
-define(STATUS_CHUNK, 111).
-define(STATUS_FILE_NOT_FOUND, 112).
-include_lib("kernel/include/file.hrl").

%Este modulo se encarga de las descargas de archivos por TCP.

%% La funcion download_tcp_name solicita un archivo por TCP a un nodo conocido especifico.
%% - Busca en una lista de nodos registrados y solicita el archivo especificado a un nodo especifico
%% - Si la conexión TCP es exitosa, envía una solicitud de descarga y guarda el archivo recibido.
%% - En caso de error, registra la falla.
download_tcp_name(NodeId, FileName) ->
  case utils:get_node(NodeId) of
    {ok, #{<<"ip">> := IpBin}} ->
      spawn_link(fun() ->
        case gen_tcp:connect(binary_to_list(IpBin),
                             ?TCP_PORT,
                             [binary, {active, false}]) of
          {ok, Socket} ->
            Msg = <<"DOWNLOAD_REQUEST ", (list_to_binary(FileName))/binary, "\n">>,
            gen_tcp:send(Socket, Msg),
            receive_file(Socket, FileName),
            gen_tcp:close(Socket);
          {error, Reason} ->
            io:format("No se pudo conectar a ~s:~p - ~p~n", [IpBin, ?TCP_PORT, Reason])
        end
      end);
    not_found ->
      io:format("Nodo origen ~p no encontrado en la lista~n", [NodeId])
  end.

%% La funcion find_file busca un archivo FileName en la carpeta "compartida" 
%% y devuelve su ruta completa junto con su tamaño en bytes.
%%
%% Devuelve {FilePath, FileSize} Tupla con la ruta completa y el tamaño en bytes.
%%         Lanza un error `error({file_not_found, Reason})` si el archivo no existe
%%         o no puede accederse.
find_file(FileName) ->
  FilePath = filename:join("compartida", FileName),
  io:format("Buscando archivo en: ~s~n", [FilePath]),
  case file:read_file_info(FilePath) of
    {ok, FileInfo} ->
      {FilePath, FileInfo#file_info.size};
    {error, Reason} ->
      io:format("Error al buscar archivo: ~s, motivo: ~p~n", [FileName, Reason]),
      error({file_not_found, Reason})
  end.

%% la funcion big_file envía un archivo grande en múltiples chunks a través de un socket TCP.
%%
%% Lee bloques de tamaño ?DEFAULT_CHUNK_SIZE desde el descriptor de archivo `FD`
%% y los envía al cliente con un encabezado que incluye:
%%  - Código de estado (?STATUS_CHUNK)
%%  - Índice del chunk (16 bits)
%%  - Tamaño del bloque enviado (32 bits)
%%  
%% Continúa recursivamente hasta que se alcanza EOF.
big_file(ClientSocket, FD, ChunkIndex) ->
  case file:read(FD, ?DEFAULT_CHUNK_SIZE) of
    eof ->
      ok;
    {ok, FileContent} ->
      ContentSize = byte_size(FileContent),
      Payload =
        if ContentSize == ?DEFAULT_CHUNK_SIZE ->
             <<?STATUS_CHUNK:8/integer-unsigned-big,
               ChunkIndex:16/integer-unsigned-big,
               ?DEFAULT_CHUNK_SIZE:32/integer-unsigned-big,
               FileContent:?DEFAULT_CHUNK_SIZE/binary>>;
           true ->
             <<?STATUS_CHUNK:8/integer-unsigned-big,
               ChunkIndex:16/integer-unsigned-big,
               ContentSize:32/integer-unsigned-big,
               FileContent:ContentSize/binary>>
        end,
      gen_tcp:send(ClientSocket, Payload),
      big_file(ClientSocket, FD, ChunkIndex + 1);
    {error, Reason} ->
      error({read_failed, Reason})
  end.

%% La funcion small_file envía un archivo pequeño completo a través de un socket TCP en un solo mensaje.
%%
%% Lee el contenido completo del archivo desde el descriptor `FD` y lo envía con un
%% encabezado que contiene:
%%  - Código de estado (?STATUS_OK)
%%  - Tamaño total del archivo (32 bits)
%%  - Contenido del archivo en binario
small_file(ClientSocket, FD, FileSize) ->
  case file:read(FD, FileSize) of
    eof ->
      ok;
    {ok, FileContent} ->
      Payload =
        <<?STATUS_OK:8/integer-unsigned-big,
          FileSize:32/integer-unsigned-big,
          FileContent/binary>>,
      gen_tcp:send(ClientSocket, Payload);
    {error, Reason} ->
      error({read_failed, Reason})
  end.

%% La funcion send_file envía un archivo (pequeño o grande) a través de un socket TCP al cliente,
%% utilizando un protocolo de encabezado que informa el tamaño total y,
%% en caso de archivos grandes, el tamaño del chunk.
%%
%% El procedimiento es el siguiente:
%% 1. Intenta abrir el archivo especificado en modo binario.
%% 2. Si el archivo es pequeño (≤ ?FOUR_MB), se envía completamente con `small_file/3`.
%% 3. Si es grande, se envía un encabezado con:
%%    - 1 byte: código de estado (?STATUS_OK)
%%    - 4 bytes: tamaño del archivo (unsigned big endian)
%%    - 4 bytes: tamaño de chunk (por defecto `?DEFAULT_CHUNK_SIZE`)
%%    Luego, se transmite el archivo en bloques con `big_file/3`.
%% 4. Si el archivo no existe, se envía un código de error (?STATUS_FILE_NOT_FOUND).
send_file(ClientSocket, {FilePath, FileSize}) ->
  case file:open(FilePath, [read, binary]) of
    {ok, FD} ->
      try
        if FileSize =< ?FOUR_MB ->
             small_file(ClientSocket, FD, FileSize);
           true ->
             Payload =
               <<?STATUS_OK:8/integer-unsigned-big,
                 FileSize:32/integer-unsigned-big,
                 ?DEFAULT_CHUNK_SIZE:32/integer-unsigned-big>>,
             gen_tcp:send(ClientSocket, Payload),
             big_file(ClientSocket, FD, 0)
        end
      after
        file:close(FD),
        io:format("Cerrando socket despues de enviar archivo~n"),
        gen_tcp:close(ClientSocket)
      end;
    {error, Reason} ->
      gen_tcp:send(ClientSocket, <<?STATUS_FILE_NOT_FOUND:8>>),
      io:format("No se encuentra el archivo: ~p~n", [Reason])
  end.

%% La funcion receive_file recibe un archivo (pequeño o grande) desde un socket TCP,
%% manejando el protocolo de control que define si el archivo fue
%% encontrado y su tamaño, y determinando si se debe usar la
%% lógica de descarga para archivos pequeños o grandes.
%%
%% El protocolo espera los siguientes pasos:
%% 1. Leer 5 bytes iniciales: 1 byte de estado (`?STATUS_OK`) + 4 bytes de tamaño.
%% 2. Si el archivo es pequeño (≤ ?FOUR_MB), se recibe todo de una vez.
%% 3. Si es grande, se recibe el tamaño del chunk (4 bytes) y se descarga por partes.
%%
%% También maneja errores como archivo no encontrado o conexión cerrada.
receive_file(Socket, FileName) ->
  io:format("Recibiendo archivo: ~s~n", [FileName]),
  case gen_tcp:recv(Socket, 5, 10000) of
    {ok, <<?STATUS_OK:8, FileSize:32/big-unsigned-integer>>} ->
      io:format("Archivo encontrado. tamanio: ~p bytes~n", [FileSize]),
      Result =
        if FileSize =< ?FOUR_MB ->
             receive_small_file(Socket, FileName, FileSize);
           true ->
             case gen_tcp:recv(Socket, 4, 10000) of
               {ok, _ChunkSize} ->
                 io:format("Recibiendo archivo grande ~n"),
                 receive_big_file(Socket, FileName, FileSize,0);
               {error, Reason} ->
                 io:format("Error al recibir tamanioo de chunk: ~p~n", [Reason]),
                 {error, Reason}
             end
        end,
      gen_tcp:close(Socket),
      Result;
    {ok, <<StatusCode:8>>} ->
      utils:handle_file_error(StatusCode),
      gen_tcp:close(Socket);
   
    {error, closed} ->
      io:format("Conexion cerrada inesperadamente durante la descarga.~n"),
      gen_tcp:close(Socket);
    {error, Reason} ->
      io:format("Error al recibir respuesta: ~p~n", [Reason]),
      gen_tcp:close(Socket);
     {ok, Unexpected} ->
      io:format("Respuesta inesperada del servidor: ~p~n", [Unexpected]),
      gen_tcp:close(Socket),
      {error, unexpected_response}
  end.

%% La funcion receive_small_file asume que el archivo completo puede recibirse en una única
%% llamada a `gen_tcp:recv/3`. El contenido se guarda en el directorio 
%% "descargas/" con el nombre proporcionado en `FileName`.
receive_small_file(Socket, FileName, FileSize) ->
  case gen_tcp:recv(Socket, FileSize, 10000) of
    {ok, FileContent} ->
      FilePath = filename:join("descargas", FileName),
      io:format("Guardando archivo pequenio en: ~s~n", [FilePath]),
      case file:write_file(FilePath, FileContent) of
        ok ->
          io:format("Archivo ~s descargado exitosamente (~p bytes)~n", [FileName, FileSize]);
        {error, Reason} ->
          io:format("Error al guardar archivo: ~p~n", [Reason])
      end;
    {error, Reason} ->
      io:format("Error al recibir contenido del archivo: ~p~n", [Reason])
  end.


%% La funcion receive_big_file recibe un archivo grande a través de un socket TCP en múltiples bloques.
%% 
%% La función guarda el archivo recibido en el directorio "descargas/"
%% utilizando el nombre especificado en `FileName`. Se espera recibir 
%% `TotalSize` bytes desde el `Socket`, leyendo en bloques de `ChunkSize` bytes.
receive_big_file(Socket, FileName, TotalSize,0) ->
  FilePath = filename:join("descargas", FileName),
  case file:open(FilePath, [write, binary]) of
    {ok, FD} ->
      try
        receive_chunks(Socket, FD, 0, TotalSize,0)
      after
        file:close(FD)
      end;
    {error, Reason} ->
      io:format("Error al crear archivo: ~p~n", [Reason])
  end.

%% La funcion receive_chunks recibe fragmentos (chunks) de un archivo a través de un socket TCP y los escribe en un descriptor de archivo hasta alcanzar el tamaño total del archivo.
%% Socket El socket TCP desde el cual se reciben los fragmentos del archivo.
%% FD El descriptor de archivo donde se escribirán los fragmentos recibidos.
%% ReceivedBytes La cantidad de bytes ya recibidos y escritos en el archivo.
%% TotalSize El tamaño total del archivo a recibir.
%% ChunkSize El tamaño del fragmento a recibir (usado para logs y recursión).
%%
%% La función recibe el encabezado de un fragmento, luego los datos del fragmento, los escribe en el archivo y se llama recursivamente hasta alcanzar el tamaño total.
receive_chunks(Socket, FD, ReceivedBytes, TotalSize,LastShown)
  when ReceivedBytes < TotalSize ->
  case gen_tcp:recv(Socket, 7, 10000) of
    {ok,
     <<?STATUS_CHUNK:8,
       _ChunkIndex:16/big-unsigned-integer,
       ActualChunkSize:32/big-unsigned-integer>>} ->
      case gen_tcp:recv(Socket, ActualChunkSize, 10000) of
        {ok, ChunkData} ->
          case file:write(FD, ChunkData) of
            ok ->
              NewReceivedBytes = ReceivedBytes + ActualChunkSize,
              NewLastShown =show_progress(NewReceivedBytes,TotalSize,LastShown),
              receive_chunks(Socket, FD, NewReceivedBytes, TotalSize,NewLastShown );
            {error, Reason} ->
              io:format("Error al escribir chunk: ~p~n", [Reason])
          end;
        {error, Reason} ->
          io:format("Error al recibir datos del chunk: ~p~n", [Reason])
      end;
    {error, Reason} ->
      io:format("Error al recibir header del chunk: ~p~n", [Reason])
  end;

receive_chunks(_Socket, _FD, ReceivedBytes, TotalSize,_LastShown) ->
  io:format("~n Descarga completa: ~p bytes de ~p bytes~n", [ReceivedBytes, TotalSize]).


%% Muestra progreso solo en múltiplos de 10%
show_progress(NewReceivedBytes, TotalSize,LastShown) ->
    Porcentaje = trunc((NewReceivedBytes / TotalSize) * 100),
    Multiplo = (Porcentaje div 10 )* 10,
    if
        Multiplo > LastShown->
            CantBlocks = Multiplo div 10 ,
            Bar = lists:duplicate(CantBlocks,$#),
            Empty = lists:duplicate(10-CantBlocks, $-),
            io:format("\r Progreso:[~s~s] ~p%~n", [Bar,Empty,Multiplo]),
            Multiplo;
        true ->
            LastShown
    end.
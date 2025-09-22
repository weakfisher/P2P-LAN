-module(node).

-export([run/0, send_hello/3, loop/3, remove_inactive_nodes/1]).

-define(UDP_PORT, 12346).
-define(TCP_PORT, 12345).

%% Inicializa el nodo para la comunicación en red:
%% 
%% 1. Abre un socket UDP en el puerto definido por ?UDP_PORT con opciones para
%%    recibir mensajes broadcast y dirección IP 0.0.0.0 (todas las interfaces).
%% 2. Abre un socket TCP en ?TCP_PORT para aceptar conexiones entrantes.
%% 3. Obtiene un ID válido para el nodo mediante broadcast UDP.
%% 4. Carga la lista de archivos compartidos localmente.
%% 5. Inicializa la tabla de registro de nodos conocidos.
%% 6. Registra el proceso actual bajo el nombre del nodo.
%% 7. Crea procesos para:
%%    - manejar conexiones TCP entrantes (tcp_handler:tcp_loop/2).
%%    - la interfaz CLI interactiva (cli:cli/2).
%%    - enviar mensajes periódicos "hello" para anunciarse (hello_sender).
%% 8. Entra en el loop principal para manejar mensajes UDP.
run() ->
  case gen_udp:open(?UDP_PORT, [binary, {active, true}, {reuseaddr, true}, {broadcast, true}, {ip, {0, 0, 0, 0}}]) of
    {ok, UdpSocket} ->
      case gen_tcp:listen(?TCP_PORT, [binary, {active, false}, {reuseaddr, true}]) of
        {ok, TcpSocket} ->
          io:format("Obteniendo un ID valido...~n"),
          Id = get_valid_id(UdpSocket, []),
          register(node, self()),
          spawn(tcp_handler, tcp_loop, [TcpSocket,Id]),
          spawn(cli, cli, [Id]),
          utils:init_register_table(),
          register(hello_sender, spawn_link(fun() -> send_hello(UdpSocket, Id, ?TCP_PORT) end)),
          erlang:send_after(5000,self(), update),
          loop(UdpSocket, Id, [Id]);
         {error, Reason} ->
          io:format("Error al iniciar el servidor TCP: ~p~n", [Reason]),
          {error, Reason}
      end;
    {error, Reason} ->
      io:format("Error al iniciar el servidor UDP: ~p~n", [Reason]),
      {error, Reason}
  end.

%% La funcion get_valid_id genera un ID aleatorio para el nodo y verifica que sea único en la red.
%%
%% Procedimiento:
%% 1. Obtiene un ID aleatorio con `utils:get_random_id/0`.
%% 2. Verifica que no haya sido probado antes (para evitar repeticiones infinitas).
%% 3. Envía un "name request" vía UDP para verificar si el ID ya está en uso.
%% 4. Espera respuesta para saber si el nombre es inválido (ya usado).
%%    - Si es inválido, espera un tiempo aleatorio entre 2 y 10 segundos y
%%      vuelve a intentar con otro ID.
%%    - Si es válido, devuelve el ID convertido a binario.
%% 5. Si falla el envío del name request, finaliza el nodo con error.
get_valid_id(UdpSocket, TriedIds) ->
  Id = utils:get_random_id(),
  case lists:member(Id, TriedIds) of
    true ->
      get_valid_id(UdpSocket, TriedIds);
    false ->
      try
        send_name_request(UdpSocket, Id),
        erlang:send_after(5000, self(), timeout),
        case wait_invalid_name(UdpSocket, Id) of
          true ->
            RandSleep = 2000 + rand:uniform(8000),
            timer:sleep(RandSleep),
            get_valid_id(UdpSocket, [Id | TriedIds]);
          false ->
            list_to_binary(Id)
        end
      catch
        error:{failed_name_request, Reason} ->
          io:format("No fue posible hacer el name request: ~p~n", [Reason]),
          erlang:halt(1)
      end
  end.

%% send_name_request envía un mensaje broadcast UDP para verificar si un ID está en uso.
%% El mensaje enviado tiene el formato:
%% <<"NAME_REQUEST ", Id, "\n">>
%% Se envía al puerto ?UDP_PORT en la dirección broadcast 255.255.255.255.
%%  UdpSocket Socket UDP para enviar mensajes.
%%  ok si el envío fue exitoso; lanza error si falla.
send_name_request(UdpSocket, Id) ->
  Msg = <<"NAME_REQUEST ", (list_to_binary(Id))/binary, "\n">>,
  case gen_udp:send(UdpSocket, {255, 255, 255, 255}, ?UDP_PORT, Msg) of
    ok ->
      ok;
    {error, Reason} ->
      error({failed_name_request, Reason})
  end.

%% wait_invalid_name espera hasta 5 segundos por UDP que confirme si un ID es inválido.
%% Escucha mensajes UDP y analiza si alguno contiene la cadena:
%%"INVALID_NAME <Id>"
%%
%% donde `<Id>` es el ID consultado. Si se recibe ese mensaje, retorna `true`.
%% Si no se recibe nada en 5 segundos, retorna `false` desde el proceso get_valid_id le llega un mensaje timeout.
%%
%% wait_invalid_name(socket(), string()) -> boolean()
%%

wait_invalid_name(Socket, Id) ->
  receive
    {udp, _Socket, _Ip, _Port, Msg} ->
      MsgStr = binary_to_list(Msg),
      case string:tokens(MsgStr, " \n") of
        ["INVALID_NAME", OtherId] when OtherId =:= Id ->
          true;
        _ ->
          wait_invalid_name(Socket, Id)
      end;
    timeout ->
      false
  end.

%% send_hello envía periódicamente mensajes broadcast UDP tipo "HELLO" para anunciar
%% la presencia del nodo en la red.
%% Formato del mensaje:
%% <<"HELLO ", Id, " ", Port, "\n">>
%% El mensaje se envía al puerto ?UDP_PORT a la dirección broadcast 255.255.255.255.
%% La función se ejecuta recursivamente enviando el mensaje cada 15 a 20 segundos
%% aproximadamente, hasta recibir el mensaje `stop` para detenerse.
send_hello(Socket, Id, Port) ->
  receive
    stop ->
      io:format("Deteniendo envio de HELLO~n"),
      exit(normal)
  after 0 ->
    Mesg = <<"HELLO ", Id/binary, " ", (integer_to_binary(Port))/binary, "\n">>,
    gen_udp:send(Socket, {255, 255, 255, 255}, ?UDP_PORT, Mesg),
    timer:sleep(15000 + rand:uniform(5000)),
    send_hello(Socket, Id, Port)
  end.

%% loop es el bucle principal que escucha mensajes UDP y procesa anuncios y solicitudes.
%%
%% Comportamiento:
%%  - Escucha mensajes UDP entrantes.
%%  - Si recibe el mensaje `stop`, cierra el socket UDP y termina el proceso.
%%  - Para cada mensaje UDP recibido, crea un proceso separado para procesarlo
%%    mediante `process_udp_message/5`.
%%  - Cada 5 segundos invoca `remove_inactive_nodes/1` para eliminar nodos que estuvieron inactivos por mas de 45 segundos pues le llega el mensaje update desde run y luego lo ejecuta inductivamente
loop(Socket, MyId, MyRequestedIds) ->
  receive
    stop ->
      gen_udp:close(Socket),
      exit(normal);
    {udp, _Socket, Ip, _Port, Msg} ->
      
        process_udp_message(Ip, Msg, Socket, MyId, MyRequestedIds),
      
        loop(Socket, MyId, MyRequestedIds);
    update ->
      remove_inactive_nodes(45),
      erlang:send_after(5000, self(),update),
      loop(Socket,MyId,MyRequestedIds)
  end.

%% process_udp_message procesa mensajes UDP recibidos en el nodo.
%%
%% Soporta los siguientes tipos de mensajes:
%% 
%% 1. "HELLO <NodeId> <Port>":
%%    - Si el NodeId no es igual al propio, actualiza la tabla de nodos
%%      conocidos con la IP, puerto y timestamp actual.
%%
%% 2. "NAME_REQUEST <ReqId>":
%%    - Si ReqId coincide con el ID del nodo local o está en la lista
%%      de IDs ya solicitados, responde con un mensaje "INVALID_NAME <ReqId>".
%%    - En caso contrario, solo imprime que recibió la solicitud.
%%
%% 3. Cualquier otro mensaje se imprime como no reconocido.
process_udp_message(Ip, Msg, Socket, MyId, MyRequestedIds) ->
  MsgStr = binary_to_list(Msg),
  case string:tokens(MsgStr, " \n") of
    ["HELLO", NodeId, PortStr] ->
      case NodeId =:= binary_to_list(MyId) of
        true ->
          ok;  
        false ->
          Port = list_to_integer(PortStr),
          CurrentTime = os:system_time(second),
          NodeInfo = #{
            <<"ip">> => list_to_binary(inet:ntoa(Ip)),
            <<"port">> => Port,
            last_seen => CurrentTime
          },
          utils:put_node(NodeId, NodeInfo)
      end;
    ["NAME_REQUEST", ReqId] ->
      case (ReqId =:= binary_to_list(MyId)) orelse lists:member(ReqId, MyRequestedIds) of
        true ->
          InvalidMsg = <<"INVALID_NAME ", (list_to_binary(ReqId))/binary, "\n">>,
          gen_udp:send(Socket, Ip, ?UDP_PORT, InvalidMsg),
          io:format("Enviado INVALID_NAME a ~p por ID repetido: ~s~n", [Ip, ReqId]);
        false ->
          io:format("NAME_REQUEST recibido de ~p con ID ~s~n", [Ip, ReqId])
      end;
    _Other ->
      io:format("Mensaje no reconocido: ~s~n", [MsgStr])
  end.

%% remove_inactive_nodes elimina nodos de la tabla de nodos conocidos que no han sido vistos
%% en los últimos `Timeout` segundos donde Timeout = 45 segundo.
%%
%% Obtiene la hora actual y compara con el campo `last_seen` de cada nodo.
%% Si la diferencia supera `Timeout`, elimina el nodo usando `utils:delete_node/1`.
%%
%%Parametro  Timeout, Tiempo en segundos para considerar un nodo como inactivo.
remove_inactive_nodes(Timeout) ->
  CurrentTime = os:system_time(second),
  lists:foreach( 
    fun({Id, #{last_seen := LastSeen}}) ->
      if CurrentTime - LastSeen > Timeout -> utils:delete_node(Id);
         true -> ok
      end
    end,
    utils:all_nodes()
  ).
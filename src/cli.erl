-module(cli).

-export([cli/1]).

%% Interfaz de línea de comandos (CLI) interactiva para manejar operaciones
%% sobre nodos y archivos compartidos.
%%
%% Muestra un menú con opciones para:
%%  1. Mostrar el ID del nodo actual.
%%  2. Listar archivos disponibles.
%%  3. Buscar archivos mediante búsqueda TCP con patrón.
%%  4. Descargar archivo especificando nodo y nombre.
%%  5. Descargar archivos por nombre desde todos los nodos.
%%  6. Ver lista de nodos conocidos. 
%%  7. Salir del CLI cerrando recursos y procesos.
%%
%% La función se llama recursivamente para mantener la interacción hasta salir.
cli(NodeId) ->
  io:format("~nLista de comandos:~n"),
  io:format("1: ver id~n"),
  io:format("2: listar archivos~n"),
  io:format("3: buscar archivos~n"),
  io:format("4: descargar archivo por nodo y nombre~n"),
  io:format("5: Mostrar lista de nodos conocidos~n"),
  io:format("6: salir~n"),

  case io:get_line("Comando: ") of
    "1\n" ->
      io:format("El ID del nodo es: ~s~n", [NodeId]),
      cli(NodeId);
    "2\n" ->
      io:format("Archivos compartidos:~n"),
      utils:shared_files(),
      cli(NodeId);
    "3\n" ->
      PatternLine = io:get_line("Buscar por TCP (nombre o wildcard): "),
      Pattern = string:trim(PatternLine),
      tcp_search:buscar_tcp(NodeId, Pattern),
      cli(NodeId);
    "4\n" ->
      NodeIdLine = string:trim(io:get_line("Ingrese el ID del nodo objetivo: ")),
      case utils:get_node(NodeIdLine) of
        {ok, _Info} ->
          FileNameLine = io:get_line("Ingrese el nombre del archivo a descargar: "),
          FileName = string:trim(FileNameLine),
          file_download:download_tcp_name(NodeIdLine, FileName);
        not_found ->
          io:format("El nodo ~s no pertenece a la lista de nodos conocidos.~n", [NodeIdLine])
      end,
      cli(NodeId);

    "5\n" ->
      Nodos = utils:all_nodes(),
      io:format("Nodos conocidos: ~n"),
      lists:foreach(
        fun({Id, Info}) ->
            io:format("ID: ~s~n", [Id]),
            io:format("  IP: ~s~n", [binary_to_list(maps:get(<<"ip">>, Info))]),
            io:format("  Puerto: ~p~n", [maps:get(<<"port">>, Info)]),
            io:format("  Ultima vez visto: ~p~n~n", [maps:get(last_seen, Info)])
        end,
        Nodos
      ),
      cli(NodeId);
    "6\n" ->
      io:format("Cerrando CLI...~n"),
      
      node ! stop,
      hello_sender ! stop,
      timer:sleep(1),
      init:stop();

    _ ->
      io:format("Comando no reconocido. Ingrese 1, 2, 3, 4, 5, 6 o 7. ~n"),
      cli(NodeId)
  end.

-module(utils).

-export([get_random_id/0, file_match/1, handle_file_error/1, shared_files/0,
         init_register_table/0, get_node/1, put_node/2, delete_node/1, all_nodes/0]).


-define(STATUS_FILE_NOT_FOUND, 112).
-define(STATUS_OPEN_FAILED, 113).
-define(STATUS_READ_FAILED, 114).
-define(STATUS_BAD_REQUEST, 115).
-define(SHARED_DIR, "compartida").

%% La funion get_random_id genera un ID aleatorio de 4 caracteres
get_random_id() ->
  AllowedChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
  lists:foldl(fun(_, Acc) ->
                 [lists:nth(
                    rand:uniform(length(AllowedChars)), AllowedChars)]
                 ++ Acc
              end,
              [],
              lists:seq(1, 4)).

%% handle_file_error muestra mensajes descriptivos de error según el código de estado recibido.
%%
%% Maneja los códigos de error comunes en la transferencia de archivos:
%%   - ?STATUS_FILE_NOT_FOUND
%%   - ?STATUS_OPEN_FAILED
%%   - ?STATUS_READ_FAILED
%%   - ?STATUS_BAD_REQUEST
%%
%% Para códigos desconocidos, imprime el código recibido.
handle_file_error(StatusCode) ->
  case StatusCode of
    ?STATUS_FILE_NOT_FOUND ->
      io:format("Error: Archivo no encontrado~n");
    ?STATUS_OPEN_FAILED ->
      io:format("Error: No se pudo abrir el archivo~n");
    ?STATUS_READ_FAILED ->
      io:format("Error: Error al leer el archivo~n");
    ?STATUS_BAD_REQUEST ->
      io:format("Error: Solicitud invalida~n");
    _ ->
      io:format("Error desconocido: ~p~n", [StatusCode])
  end.

%% shared_files devuelve la lista de archivos compartidos en el directorio correspondiente
shared_files() ->
    ok = make_directs(?SHARED_DIR),
    case file:list_dir(?SHARED_DIR) of
        {ok, []} ->
            io:format("Directorio Vacio~n");
        {ok, List} ->
            lists:foreach(
                fun(File) ->
                    case file:read_file_info(filename:join(?SHARED_DIR, File)) of
                        {ok, _} ->
                            io:format("- ~p ~n", [File]);
                        {error, Reason} ->
                            io:format("No se pudo obtener info de ~p: ~p~n", [File, Reason])
                    end
                end,
                List
            );
        {error, Reason} ->
            io:format("No se pudo listar el directorio ~p: ~p~n", [?SHARED_DIR, Reason])
    end.

make_directs(Dir) ->
    case filelib:is_dir(Dir) of
        true ->
            ok;
        false ->
             file:make_dir(Dir)
    end.


%%file_match busca archivos en la carpeta "compartida" 
%% que coincidan con un patrón dado.
%% Soporta:
%%   - `"*.ext"`: retorna todos los archivos con extensión `.ext`.
%%   - Nombre exacto: retorna el archivo si existe con ese nombre exacto.
%%   - `"*"`: retorna todos los archivos.
%%   - `"nombre*"`: retorna todos los archivos que empiezan con nombre.
%%
%% Si el patrón no contiene punto o está mal formado, se imprime un mensaje de error
%% y se retorna una lista vacía.
%% Devuelve Lista de archivos que coinciden con el patrón, o `[]` si no hay coincidencias.
file_match(Pattern) ->
  case file:list_dir("compartida") of
    {ok, []} ->
      [];
    {ok, Files} ->
      case Pattern of
        "*" ->
          Files;
        _ ->
          case string:right(Pattern, 1) of
            "*" ->
              Prefix = string:substr(Pattern, 1, length(Pattern) - 1),
              lists:filter(
                fun(Filename) -> 
                  string:str(Filename, Prefix) == 1 
                end, 
                Files
              );
            _ ->
              Tokens = string:tokens(Pattern, "."),
              case Tokens of
                [Name, Extension] ->
                  case Name of
                    "*" ->
                      lists:filter(
                        fun(Filename) -> filename:extension(Filename) =:= "." ++ Extension end,
                        Files
                      );
                    _ ->
                      lists:filter(
                        fun(Filename) -> Filename == Pattern end,
                        Files
                      )
                  end;
                _ ->
                  io:format("Patron invalido: ~s~n", [Pattern]),
                  {error, terminar}
              end
          end
      end;
    {error, Reason} ->
      io:format("Error al listar directorio: ~p~n", [Reason]),
      {error, terminar}
  end.

%Crea la tabla ETS.
init_register_table() ->
  case ets:info(nodes_register) of
    undefined -> ets:new(nodes_register, [named_table, public, set]), ok;
    _ -> ok
  end.

%Inserta un nodo en la tabla. 
get_node(Id) ->
  case ets:lookup(nodes_register, Id) of
    [{Id, Info}] -> {ok, Info};
    [] -> not_found
  end.

%Busca un nodo en la tabla. 
put_node(Id, Info) ->
  ets:insert(nodes_register, {Id, Info}).

%Elimina un nodo de la tabla. 
delete_node(Id) ->
  ets:delete(nodes_register, Id).

%Devuelve todos los nodos de la tabla. 
all_nodes() ->
  ets:tab2list(nodes_register).

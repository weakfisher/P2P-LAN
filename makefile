all: prepare compile run
prepare:
	mkdir -p ebin
	mkdir -p compartida
	mkdir -p descargas

compile:
	erlc -o ebin src/utils.erl
	erlc -o ebin src/node.erl
	erlc -o ebin src/tcp_handler.erl
	erlc -o ebin src/tcp_search.erl
	erlc -o ebin src/file_download.erl
	erlc -o ebin src/cli.erl
run:
	erl -pa ebin -noshell -s node run -s init stop
clean:
	rm -rf ebin

.PHONY: all prepare compile run clean
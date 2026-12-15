build:
	go build -o splash-top .

install: build
	install -m 700 splash-top $(HOME)/.local/bin/splash-top

clean:
	rm -f splash-top

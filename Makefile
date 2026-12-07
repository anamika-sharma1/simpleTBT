CXX      ?= g++
CXXFLAGS ?= -O2 -std=c++17 -Wall -Wextra

tbt: tbt.cpp
	$(CXX) $(CXXFLAGS) -o $@ $<

run: tbt
	./tbt

clean:
	rm -f tbt

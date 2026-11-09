# PGXS build of the `cell` extension. Run inside the pgdev image: scripts/pgxs.sh [target]
MODULE_big = cell
SRCS = $(wildcard *.c)
OBJS = $(filter-out agent_sm_test.o state_test.o, $(patsubst %.c,%.o,$(SRCS)))
PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
PG_CPPFLAGS = -I$(srcdir) -Wall -Wextra -Wno-unused-parameter -Wno-sign-compare -Wno-missing-field-initializers
SHLIB_LINK = -lssl -lcrypto
include $(PGXS)

# Compile every source to an object without linking (useful while parts are missing).
.PHONY: objs sim state_test
objs: $(OBJS)

# Standalone programs (no PostgreSQL server needed): the agent state machine simulator and the state tests.
# They are built with the server's headers for types only; they must not call server functions.
sim: agent_sm_test.c agent_sm.c agent_sm.h
	$(CC) -O2 -Wall -I$(shell $(PG_CONFIG) --includedir-server) -DCELL_STANDALONE -o agent_sm_test agent_sm_test.c agent_sm.c && ./agent_sm_test

STATE_TEST_EXTRA = util.c state.c reads.c -lm
state_test: state_test.c state.h util.c state.c reads.c
	$(CC) -O2 -Wall -I$(shell $(PG_CONFIG) --includedir-server) -DCELL_STANDALONE -o state_test state_test.c $(STATE_TEST_EXTRA) -lssl -lcrypto && ./state_test

/*
 * LD_PRELOAD shim that makes every fsync and fdatasync take longer, to model a
 * slower disk in the same way for every engine.
 *
 *   cc -O2 -shared -fPIC -o sync_delay.so sync_delay.c -ldl
 *   SYNC_DELAY_US=1000 LD_PRELOAD=./sync_delay.so <program>
 *
 * Each call does the real sync first and then waits for SYNC_DELAY_US more
 * microseconds. With SYNC_DELAY_REPORT set, the number of calls goes to stderr
 * at exit, which also shows whether a program goes through the shim at all.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

/* Sleeping overshoots by about this much, so spin for the end of the wait. */
#define SPIN_NS 80000

static int (*real_fsync)(int);
static int (*real_fdatasync)(int);
static int64_t delay_ns;
static atomic_long fsyncs, fdatasyncs;

__attribute__((constructor)) static void init(void) {
  real_fsync = (int (*)(int))dlsym(RTLD_NEXT, "fsync");
  real_fdatasync = (int (*)(int))dlsym(RTLD_NEXT, "fdatasync");
  const char *us = getenv("SYNC_DELAY_US");
  delay_ns = us ? atoll(us) * 1000 : 0;
}

__attribute__((destructor)) static void report(void) {
  if (getenv("SYNC_DELAY_REPORT"))
    fprintf(stderr, "sync_delay: fsync=%ld fdatasync=%ld\n",
            atomic_load(&fsyncs), atomic_load(&fdatasyncs));
}

static int64_t now_ns(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return t.tv_sec * INT64_C(1000000000) + t.tv_nsec;
}

static void wait_ns(int64_t ns) {
  int64_t end = now_ns() + ns;
  int64_t wake = end - SPIN_NS;
  if (ns > SPIN_NS) {
    struct timespec t = {wake / 1000000000, wake % 1000000000};
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &t, NULL) == EINTR) {
    }
  }
  while (now_ns() < end) {
  }
}

static int delayed(int (*sync)(int), int fd) {
  int result = sync(fd);
  if (delay_ns > 0) {
    int error = errno;
    wait_ns(delay_ns);
    errno = error;
  }
  return result;
}

int fsync(int fd) {
  atomic_fetch_add(&fsyncs, 1);
  return delayed(real_fsync, fd);
}

int fdatasync(int fd) {
  atomic_fetch_add(&fdatasyncs, 1);
  return delayed(real_fdatasync, fd);
}

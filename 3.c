#define _POSIX_C_SOURCE 200809L

#include <pthread.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#define NUM_READERS 4
#define NUM_WRITERS 2
#define READER_ITERATIONS 8
#define WRITER_ITERATIONS 6

typedef struct {
  int id;
} ThreadParams;

static int shared_resource = 0;
static int read_count = 0;
static int write_count = 0;

static sem_t resource;
static sem_t read_try;
static sem_t service_queue;
static sem_t read_count_lock;
static sem_t write_count_lock;

static unsigned int seed_for_thread(int id, int salt) {
  return (unsigned int)time(NULL) ^ (unsigned int)(id * 7919 + salt * 104729);
}

static void random_sleep_ms(unsigned int *seed, int max_ms) {
  int ms = rand_r(seed) % (max_ms + 1);
  struct timespec ts;
  ts.tv_sec = ms / 1000;
  ts.tv_nsec = (long)(ms % 1000) * 1000000L;
  nanosleep(&ts, NULL);
}

static void *reader_thread(void *arg) {
  ThreadParams *params = (ThreadParams *)arg;
  int id = params->id;
  unsigned int seed = seed_for_thread(id, 17);

  for (int i = 0; i < READER_ITERATIONS; i++) {
    sem_wait(&service_queue);
    sem_wait(&read_try);
    sem_wait(&read_count_lock);
    read_count++;
    if (read_count == 1) {
      sem_wait(&resource);
    }
    int active_readers_snapshot = read_count;
    sem_post(&read_count_lock);
    sem_post(&read_try);
    sem_post(&service_queue);

    printf("[Reader %d] Reading resource: %d (Active Readers: %d)\n",
           id,
           shared_resource,
           active_readers_snapshot);
    random_sleep_ms(&seed, 1000);

    sem_wait(&read_count_lock);
    read_count--;
    if (read_count == 0) {
      sem_post(&resource);
    }
    sem_post(&read_count_lock);

    random_sleep_ms(&seed, 3000);
  }

  return NULL;
}

static void *writer_thread(void *arg) {
  ThreadParams *params = (ThreadParams *)arg;
  int id = params->id;
  unsigned int seed = seed_for_thread(id, 31);

  for (int i = 0; i < WRITER_ITERATIONS; i++) {
    sem_wait(&write_count_lock);
    write_count++;
    if (write_count == 1) {
      sem_wait(&read_try);
    }
    sem_post(&write_count_lock);

    sem_wait(&service_queue);
    sem_wait(&resource);
    sem_post(&service_queue);

    shared_resource += 5;
    printf("[Writer %d] Writing to resource: %d\n", id, shared_resource);
    random_sleep_ms(&seed, 1500);

    sem_post(&resource);

    sem_wait(&write_count_lock);
    write_count--;
    if (write_count == 0) {
      sem_post(&read_try);
    }
    sem_post(&write_count_lock);

    random_sleep_ms(&seed, 5000);
  }

  return NULL;
}

int main(void) {
  pthread_t readers[NUM_READERS];
  pthread_t writers[NUM_WRITERS];
  ThreadParams reader_params[NUM_READERS];
  ThreadParams writer_params[NUM_WRITERS];

  sem_init(&resource, 0, 1);
  sem_init(&read_try, 0, 1);
  sem_init(&service_queue, 0, 1);
  sem_init(&read_count_lock, 0, 1);
  sem_init(&write_count_lock, 0, 1);

  for (int i = 0; i < NUM_READERS; i++) {
    reader_params[i].id = i + 1;
    pthread_create(&readers[i], NULL, reader_thread, &reader_params[i]);
  }

  for (int i = 0; i < NUM_WRITERS; i++) {
    writer_params[i].id = i + 1;
    pthread_create(&writers[i], NULL, writer_thread, &writer_params[i]);
  }

  for (int i = 0; i < NUM_READERS; i++) {
    pthread_join(readers[i], NULL);
  }
  for (int i = 0; i < NUM_WRITERS; i++) {
    pthread_join(writers[i], NULL);
  }

  sem_destroy(&resource);
  sem_destroy(&read_try);
  sem_destroy(&service_queue);
  sem_destroy(&read_count_lock);
  sem_destroy(&write_count_lock);

  return 0;
}

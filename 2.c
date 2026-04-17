#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#define NUM_ROVERS 5
#define INITIAL_BATTERY 50
#define EXPLORING_DRAIN 10
#define WAITING_DRAIN 5
#define CHARGING_GAIN 15
#define EMERGENCY_LEVEL 20
#define SIMULATION_SECONDS 35

typedef struct {
  int id;
} RoverParams;

static int battery[NUM_ROVERS];
static bool waiting_for_charge[NUM_ROVERS];
static bool charging[NUM_ROVERS];
static bool cable_in_use[NUM_ROVERS];

static bool stop_simulation = false;
static bool rover_failed[NUM_ROVERS];

static pthread_mutex_t monitor_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t monitor_cond = PTHREAD_COND_INITIALIZER;

static int left_cable(int rover_id) {
  return rover_id;
}

static int right_cable(int rover_id) {
  return (rover_id + 1) % NUM_ROVERS;
}

static bool has_waiting_emergency_other_than(int rover_id) {
  for (int i = 0; i < NUM_ROVERS; i++) {
    if (i == rover_id) {
      continue;
    }
    if (waiting_for_charge[i] && battery[i] < EMERGENCY_LEVEL) {
      return true;
    }
  }
  return false;
}

static bool can_start_charging(int rover_id) {
  int lc = left_cable(rover_id);
  int rc = right_cable(rover_id);

  if (cable_in_use[lc] || cable_in_use[rc]) {
    return false;
  }

  if (battery[rover_id] >= EMERGENCY_LEVEL && has_waiting_emergency_other_than(rover_id)) {
    return false;
  }

  return true;
}

static bool spend_one_second_waiting(int rover_id) {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  ts.tv_sec += 1;

  int rc = pthread_cond_timedwait(&monitor_cond, &monitor_mutex, &ts);
  if (rc != 0 && rc != ETIMEDOUT) {
    return false;
  }

  if (stop_simulation) {
    return false;
  }

  battery[rover_id] -= WAITING_DRAIN;
  if (battery[rover_id] <= 0) {
    battery[rover_id] = 0;
    rover_failed[rover_id] = true;
    stop_simulation = true;
    printf("[Rover %d] FAILURE: Battery depleted while waiting for cables.\n", rover_id + 1);
    pthread_cond_broadcast(&monitor_cond);
    return false;
  }

  return true;
}

static void *rover_thread(void *arg) {
  RoverParams *params = (RoverParams *)arg;
  int id = params->id;

  while (true) {
    sleep(1);

    pthread_mutex_lock(&monitor_mutex);
    if (stop_simulation) {
      pthread_mutex_unlock(&monitor_mutex);
      break;
    }

    battery[id] -= EXPLORING_DRAIN;
    if (battery[id] <= 0) {
      battery[id] = 0;
      rover_failed[id] = true;
      stop_simulation = true;
      printf("[Rover %d] FAILURE: Battery depleted while exploring.\n", id + 1);
      pthread_cond_broadcast(&monitor_cond);
      pthread_mutex_unlock(&monitor_mutex);
      break;
    }

    bool needs_charge = (battery[id] <= 60);
    pthread_mutex_unlock(&monitor_mutex);

    if (!needs_charge) {
      continue;
    }

    pthread_mutex_lock(&monitor_mutex);
    waiting_for_charge[id] = true;

    while (!stop_simulation && !can_start_charging(id)) {
      if (!spend_one_second_waiting(id)) {
        break;
      }
    }

    if (stop_simulation || rover_failed[id]) {
      waiting_for_charge[id] = false;
      pthread_mutex_unlock(&monitor_mutex);
      break;
    }

    waiting_for_charge[id] = false;
    charging[id] = true;
    cable_in_use[left_cable(id)] = true;
    cable_in_use[right_cable(id)] = true;

    printf("[Rover %d] Started charging at %d%% battery.\n", id + 1, battery[id]);
    pthread_mutex_unlock(&monitor_mutex);

    while (true) {
      sleep(1);

      pthread_mutex_lock(&monitor_mutex);
      if (stop_simulation) {
        cable_in_use[left_cable(id)] = false;
        cable_in_use[right_cable(id)] = false;
        charging[id] = false;
        pthread_cond_broadcast(&monitor_cond);
        pthread_mutex_unlock(&monitor_mutex);
        return NULL;
      }

      battery[id] += CHARGING_GAIN;
      if (battery[id] > 100) {
        battery[id] = 100;
      }

      if (battery[id] >= 80) {
        printf("[Rover %d] Stopped charging at %d%% battery.\n", id + 1, battery[id]);
        cable_in_use[left_cable(id)] = false;
        cable_in_use[right_cable(id)] = false;
        charging[id] = false;
        pthread_cond_broadcast(&monitor_cond);
        pthread_mutex_unlock(&monitor_mutex);
        break;
      }

      pthread_mutex_unlock(&monitor_mutex);
    }
  }

  return NULL;
}

static void *timer_thread(void *arg) {
  (void)arg;
  sleep(SIMULATION_SECONDS);

  pthread_mutex_lock(&monitor_mutex);
  stop_simulation = true;
  pthread_cond_broadcast(&monitor_cond);
  pthread_mutex_unlock(&monitor_mutex);

  return NULL;
}

int main(void) {
  pthread_t rovers[NUM_ROVERS];
  RoverParams params[NUM_ROVERS];
  pthread_t timer;

  for (int i = 0; i < NUM_ROVERS; i++) {
    battery[i] = INITIAL_BATTERY;
    waiting_for_charge[i] = false;
    charging[i] = false;
    cable_in_use[i] = false;
    rover_failed[i] = false;
  }

  pthread_create(&timer, NULL, timer_thread, NULL);

  for (int i = 0; i < NUM_ROVERS; i++) {
    params[i].id = i;
    pthread_create(&rovers[i], NULL, rover_thread, &params[i]);
  }

  for (int i = 0; i < NUM_ROVERS; i++) {
    pthread_join(rovers[i], NULL);
  }
  pthread_join(timer, NULL);

  printf("\nFinal Rover Status:\n");
  for (int i = 0; i < NUM_ROVERS; i++) {
    printf("Rover %d -> Battery: %d%% | Status: %s\n",
           i + 1,
           battery[i],
           rover_failed[i] ? "FAILED" : "ACTIVE");
  }

  return 0;
}

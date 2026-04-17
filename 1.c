#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#define MAX_WAITING_CHAIRS 5

typedef enum {
  PATIENT_NOT_WAITING = 0,
  PATIENT_WAITING = 1,
  PATIENT_CALLED = 2,
  PATIENT_DONE = 3
} PatientState;

typedef struct {
  int id;
  int arrival_time;
} PatientParams;

typedef struct {
  int visits;
  int timeouts;
  int turnaways;
  bool treated;
} PatientStats;

static int num_patients;
static int chair_wait_time;
static int max_visits;
static int return_time;

static int waiting_chairs = 0;
static PatientState* patient_state;
static bool clinic_closed = false;

static sem_t dentist;
static sem_t* patient_ready;

static pthread_mutex_t clinic_mutex = PTHREAD_MUTEX_INITIALIZER;

static void* dentist_thread_fn(void* arg);
static void* patient_thread_fn(void* arg);

static void add_seconds_to_timespec(struct timespec* ts, int seconds) { ts->tv_sec += seconds; }

static int pick_lowest_waiting_patient(void) {
  for (int i = 0; i < num_patients; i++) {
    if (patient_state[i] == PATIENT_WAITING) {
      patient_state[i] = PATIENT_CALLED;
      waiting_chairs--;
      return i;
    }
  }
  return -1;
}

int main(void) {
  FILE* fp = fopen("input.txt", "r");
  if (fp == NULL) {
    fprintf(stderr, "Failed to open input.txt\n");
    return 1;
  }

  fscanf(fp, "%d %d %d %d", &num_patients, &chair_wait_time, &max_visits, &return_time);

  PatientParams* patients = malloc(sizeof(PatientParams) * (size_t)num_patients);
  patient_state = calloc((size_t)num_patients, sizeof(PatientState));
  patient_ready = malloc(sizeof(sem_t) * (size_t)num_patients);

  for (int i = 0; i < num_patients; i++) {
    fscanf(fp, "%d", &patients[i].arrival_time);
    patients[i].id = i;
  }
  fclose(fp);

  sem_init(&dentist, 0, 0);
  for (int i = 0; i < num_patients; i++) {
    sem_init(&patient_ready[i], 0, 0);
  }

  pthread_t dentist_thread;
  pthread_t* patient_threads = malloc(sizeof(pthread_t) * (size_t)num_patients);

  pthread_create(&dentist_thread, NULL, dentist_thread_fn, NULL);
  for (int i = 0; i < num_patients; i++) {
    pthread_create(&patient_threads[i], NULL, patient_thread_fn, &patients[i]);
  }

  PatientStats** results = malloc(sizeof(PatientStats*) * (size_t)num_patients);
  for (int i = 0; i < num_patients; i++) {
    pthread_join(patient_threads[i], (void**)&results[i]);
  }

  pthread_mutex_lock(&clinic_mutex);
  clinic_closed = true;
  pthread_mutex_unlock(&clinic_mutex);
  sem_post(&dentist);

  pthread_join(dentist_thread, NULL);

  int treated_count = 0;
  for (int i = 0; i < num_patients; i++) {
    if (results[i]->treated) {
      treated_count++;
    }
    printf("Patient %d - Status: %s | Visits: %d | Timeouts: %d | Turnaways: %d\n", i + 1,
           results[i]->treated ? "TREATED" : "UNTREATED", results[i]->visits, results[i]->timeouts,
           results[i]->turnaways);
    free(results[i]);
  }

  printf("Total Treated: %d\n", treated_count);
  printf("Total Untreated: %d\n", num_patients - treated_count);

  sem_destroy(&dentist);
  for (int i = 0; i < num_patients; i++) {
    sem_destroy(&patient_ready[i]);
  }

  free(results);
  free(patient_threads);
  free(patients);
  free(patient_state);
  free(patient_ready);

  return 0;
}

static void* dentist_thread_fn(void* arg) {
  (void)arg;

  while (true) {
    sem_wait(&dentist);

    pthread_mutex_lock(&clinic_mutex);
    if (clinic_closed && waiting_chairs == 0) {
      pthread_mutex_unlock(&clinic_mutex);
      break;
    }

    int patient_id = pick_lowest_waiting_patient();
    pthread_mutex_unlock(&clinic_mutex);

    if (patient_id < 0) {
      continue;
    }

    sem_post(&patient_ready[patient_id]);
    sleep(1);

    pthread_mutex_lock(&clinic_mutex);
    patient_state[patient_id] = PATIENT_DONE;
    pthread_mutex_unlock(&clinic_mutex);
  }

  return NULL;
}

static void* patient_thread_fn(void* arg) {
  PatientParams* params = (PatientParams*)arg;
  int id = params->id;
  PatientStats* stats = calloc(1, sizeof(PatientStats));

  sleep((unsigned int)params->arrival_time);

  while (stats->visits < max_visits && !stats->treated) {
    stats->visits++;

    pthread_mutex_lock(&clinic_mutex);
    if (waiting_chairs == MAX_WAITING_CHAIRS) {
      stats->turnaways++;
      pthread_mutex_unlock(&clinic_mutex);
      sleep((unsigned int)return_time);
      continue;
    }

    waiting_chairs++;
    patient_state[id] = PATIENT_WAITING;
    pthread_mutex_unlock(&clinic_mutex);

    sem_post(&dentist);

    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    add_seconds_to_timespec(&deadline, chair_wait_time);

    int wait_result = sem_timedwait(&patient_ready[id], &deadline);
    if (wait_result == -1 && errno == ETIMEDOUT) {
      pthread_mutex_lock(&clinic_mutex);
      if (patient_state[id] == PATIENT_WAITING) {
        patient_state[id] = PATIENT_NOT_WAITING;
        waiting_chairs--;
        stats->timeouts++;
        pthread_mutex_unlock(&clinic_mutex);
        sleep((unsigned int)return_time);
        continue;
      }
      pthread_mutex_unlock(&clinic_mutex);
    } else if (wait_result == -1) {
      continue;
    }

    pthread_mutex_lock(&clinic_mutex);
    if (patient_state[id] == PATIENT_NOT_WAITING) {
      pthread_mutex_unlock(&clinic_mutex);
      continue;
    }
    pthread_mutex_unlock(&clinic_mutex);

    while (true) {
      pthread_mutex_lock(&clinic_mutex);
      if (patient_state[id] == PATIENT_DONE) {
        patient_state[id] = PATIENT_NOT_WAITING;
        stats->treated = true;
        pthread_mutex_unlock(&clinic_mutex);
        break;
      }
      pthread_mutex_unlock(&clinic_mutex);
      struct timespec spin = {0, 10000000L};
      nanosleep(&spin, NULL);
    }
  }

  return stats;
}
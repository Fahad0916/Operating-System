#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

// ----- small, readable demo sizes -----
#define NUM_ROOMS 2
#define NUM_GROUPS 5
#define NUM_BOOKS 3

#define CHAIRS_AVAILABLE 12
#define AV_KITS_AVAILABLE 1

// Named semaphores (macOS-safe)
#define SEM_ROOMS "/wp_rooms_sem"
#define SEM_CHAIRS "/wp_chairs_sem"
#define SEM_AV "/wp_av_sem"
#define SEM_CATALOG "/wp_catalog_lock"

// Shared memory catalog
#define SHM_CATALOG "/wp_catalog_shm"

static const char *kBooks[NUM_BOOKS] = {"Heart Bones", "The Alchemist",
                                       "Kafka on the Shore"};

typedef struct {
  int copies[NUM_BOOKS];
} Catalog;

typedef struct {
  int id;
  const char *name;
  int attendees;
  bool needs_av;
  int book_idx;
  int duration_ms;
} Group;

static pthread_mutex_t g_rooms_mu = PTHREAD_MUTEX_INITIALIZER;
static bool g_room_in_use[NUM_ROOMS];

static pthread_mutex_t g_print_mu = PTHREAD_MUTEX_INITIALIZER;

static void die(const char *msg) {
  int e = errno;
  fprintf(stderr, "fatal: %s (errno=%d: %s)\n", msg, e, strerror(e));
  exit(1);
}

static void logf_safe(const char *fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  pthread_mutex_lock(&g_print_mu);
  vprintf(fmt, ap);
  fflush(stdout);
  pthread_mutex_unlock(&g_print_mu);
  va_end(ap);
}

static void msleep(int ms) {
  struct timespec ts = {.tv_sec = ms / 1000, .tv_nsec = (long)(ms % 1000) * 1000000L};
  while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {
  }
}

static sem_t *sem_create_fresh(const char *name, unsigned initial) {
  sem_unlink(name); // important: prevents stale counts across runs
  sem_t *s = sem_open(name, O_CREAT | O_EXCL, 0600, initial);
  if (s == SEM_FAILED) die("sem_open(create)");
  return s;
}

static void sem_close_unlink(sem_t *s, const char *name) {
  if (s && s != SEM_FAILED) sem_close(s);
  sem_unlink(name);
}

static int room_acquire_id(void) {
  pthread_mutex_lock(&g_rooms_mu);
  int id = -1;
  for (int i = 0; i < NUM_ROOMS; i++) {
    if (!g_room_in_use[i]) {
      g_room_in_use[i] = true;
      id = i;
      break;
    }
  }
  pthread_mutex_unlock(&g_rooms_mu);
  return id;
}

static void room_release_id(int id) {
  pthread_mutex_lock(&g_rooms_mu);
  if (id >= 0 && id < NUM_ROOMS) g_room_in_use[id] = false;
  pthread_mutex_unlock(&g_rooms_mu);
}

static Catalog *catalog_create(int *out_fd) {
  shm_unlink(SHM_CATALOG); // cleanup from previous crashes/runs
  int fd = shm_open(SHM_CATALOG, O_CREAT | O_EXCL | O_RDWR, 0600);
  if (fd == -1) die("shm_open(create)");
  if (ftruncate(fd, (off_t)sizeof(Catalog)) == -1) die("ftruncate");

  void *mem =
      mmap(NULL, sizeof(Catalog), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (mem == MAP_FAILED) die("mmap");

  *out_fd = fd;
  return (Catalog *)mem;
}

static Catalog *catalog_open(int *out_fd) {
  int fd = shm_open(SHM_CATALOG, O_RDWR, 0600);
  if (fd == -1) die("shm_open(open)");
  void *mem =
      mmap(NULL, sizeof(Catalog), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (mem == MAP_FAILED) die("mmap(open)");
  *out_fd = fd;
  return (Catalog *)mem;
}

typedef struct {
  Group g;
  Catalog *cat;
  sem_t *rooms;
  sem_t *chairs;
  sem_t *av;
  sem_t *catalog_lock;
} ThreadArgs;

static void catalog_change(Catalog *cat, sem_t *lock, int book_idx, int delta,
                           const char *who) {
  if (sem_wait(lock) == -1) die("sem_wait(catalog_lock)");
  cat->copies[book_idx] += delta;
  logf_safe("[catalog] %s %s '%s' (%+d => %d)\n", who,
            (delta >= 0 ? "restocked" : "checked out"), kBooks[book_idx], delta,
            cat->copies[book_idx]);
  if (sem_post(lock) == -1) die("sem_post(catalog_lock)");
}

static void *group_main(void *p) {
  ThreadArgs *a = (ThreadArgs *)p;
  Group g = a->g;

  logf_safe("[group %d] %s arrives (%d people, book='%s', av=%s)\n", g.id, g.name,
            g.attendees, kBooks[g.book_idx], g.needs_av ? "yes" : "no");

  // Schedule a room (semaphore prevents overbooking; mutex picks specific room id).
  sem_wait(a->rooms);
  int room_id = room_acquire_id();
  if (room_id < 0) die("room_acquire_id");

  // Allocate resources.
  for (int i = 0; i < g.attendees; i++) sem_wait(a->chairs);
  if (g.needs_av) sem_wait(a->av);

  logf_safe("[group %d] got room %d + resources\n", g.id, room_id);

  // Update shared catalog.
  catalog_change(a->cat, a->catalog_lock, g.book_idx, -1, g.name);

  msleep(g.duration_ms);

  // Release resources + room.
  if (g.needs_av) sem_post(a->av);
  for (int i = 0; i < g.attendees; i++) sem_post(a->chairs);

  room_release_id(room_id);
  sem_post(a->rooms);

  logf_safe("[group %d] done, released room %d\n", g.id, room_id);
  return NULL;
}

static void staff_process(Catalog *cat, sem_t *catalog_lock) {
  unsigned seed = (unsigned)time(NULL) ^ (unsigned)getpid();
  for (int i = 0; i < 8; i++) {
    msleep(300 + (rand_r(&seed) % 500));
    int b = rand_r(&seed) % NUM_BOOKS;
    catalog_change(cat, catalog_lock, b, +1, "staff");
  }
  _exit(0);
}

int main(void) {
  memset(g_room_in_use, 0, sizeof(g_room_in_use));

  // Named semaphores: required on macOS (sem_init is not implemented).
  sem_t *rooms = sem_create_fresh(SEM_ROOMS, NUM_ROOMS);
  sem_t *chairs = sem_create_fresh(SEM_CHAIRS, CHAIRS_AVAILABLE);
  sem_t *av = sem_create_fresh(SEM_AV, AV_KITS_AVAILABLE);
  sem_t *catalog_lock = sem_create_fresh(SEM_CATALOG, 1);

  int shm_fd = -1;
  Catalog *cat = catalog_create(&shm_fd);
  for (int i = 0; i < NUM_BOOKS; i++) cat->copies[i] = 5;

  logf_safe("[manager] open: rooms=%d chairs=%d av=%d\n", NUM_ROOMS,
            CHAIRS_AVAILABLE, AV_KITS_AVAILABLE);

  pid_t pid = fork();
  if (pid == -1) die("fork");
  if (pid == 0) {
    // Child reopens shared objects to demonstrate process API usage clearly.
    munmap(cat, sizeof(*cat));
    close(shm_fd);

    int child_fd = -1;
    Catalog *child_cat = catalog_open(&child_fd);
    sem_t *child_lock = sem_open(SEM_CATALOG, 0);
    if (child_lock == SEM_FAILED) die("sem_open(child catalog lock)");
    staff_process(child_cat, child_lock);
  }

  Group groups[NUM_GROUPS] = {
      {.id = 1,
       .name = "Saturday Classics Club",
       .attendees = 4,
       .needs_av = false,
       .book_idx = 1,
       .duration_ms = 900},
      {.id = 2,
       .name = "Mystery Readers",
       .attendees = 3,
       .needs_av = true,
       .book_idx = 2,
       .duration_ms = 1200},
      {.id = 3,
       .name = "Poetry Corner",
       .attendees = 2,
       .needs_av = false,
       .book_idx = 0,
       .duration_ms = 800},
      {.id = 4,
       .name = "Philosophy Circle",
       .attendees = 4,
       .needs_av = true,
       .book_idx = 1,
       .duration_ms = 1100},
      {.id = 5,
       .name = "New Fiction Group",
       .attendees = 3,
       .needs_av = false,
       .book_idx = 0,
       .duration_ms = 900},
  };

  pthread_t th[NUM_GROUPS];
  ThreadArgs args[NUM_GROUPS];
  for (int i = 0; i < NUM_GROUPS; i++) {
    args[i] = (ThreadArgs){.g = groups[i],
                           .cat = cat,
                           .rooms = rooms,
                           .chairs = chairs,
                           .av = av,
                           .catalog_lock = catalog_lock};
    msleep(80); // stagger arrivals for more interleavings
    if (pthread_create(&th[i], NULL, group_main, &args[i]) != 0)
      die("pthread_create");
  }

  for (int i = 0; i < NUM_GROUPS; i++) pthread_join(th[i], NULL);
  waitpid(pid, NULL, 0);

  logf_safe("\n[manager] final inventory:\n");
  for (int i = 0; i < NUM_BOOKS; i++)
    logf_safe("  - %s: %d\n", kBooks[i], cat->copies[i]);

  // Cleanup (important for named semaphores + shm).
  munmap(cat, sizeof(*cat));
  close(shm_fd);
  shm_unlink(SHM_CATALOG);

  sem_close_unlink(rooms, SEM_ROOMS);
  sem_close_unlink(chairs, SEM_CHAIRS);
  sem_close_unlink(av, SEM_AV);
  sem_close_unlink(catalog_lock, SEM_CATALOG);

  return 0;
}


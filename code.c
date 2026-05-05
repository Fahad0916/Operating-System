#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <stddef.h>
#include <string.h>

#define NUM_ROOMS   3
#define NUM_GROUPS  7
#define NUM_BOOKS   3

struct Book {
    char title[50];
    int  available_copies;
};

sem_t           room_sem;
pthread_mutex_t room_mutex;    
pthread_mutex_t inventory_mutex; 

int         rooms[NUM_ROOMS]       = {0};
struct Book inventory[NUM_BOOKS]   = {
    {"Heart Bones",         2},
    {"The Alchemist",       3},
    {"Kafka on the Shore",  2}
};

void* bookClub(void* arg) {
    int id = *((int*)arg);

    int book_idx = (id - 1) % NUM_BOOKS;

    printf("\nBook Club %d is requesting a room and wishes to borrow \"%s\"...\n",
           id, inventory[book_idx].title);

    sem_wait(&room_sem);

    pthread_mutex_lock(&room_mutex);
    int assigned_room = -1;
    for (int i = 0; i < NUM_ROOMS; i++) {
        if (rooms[i] == 0) {
            rooms[i] = 1;
            assigned_room = i;
            break;
        }
    }
    printf("Book Club %d assigned Room %d\n", id, assigned_room);
    pthread_mutex_unlock(&room_mutex);

    int borrowed = 0;

    pthread_mutex_lock(&inventory_mutex);
    if (inventory[book_idx].available_copies > 0) {
        inventory[book_idx].available_copies--;
        borrowed = 1;
        printf("Book Club %d borrowed \"%s\" (copies remaining: %d)\n",
               id,
               inventory[book_idx].title,
               inventory[book_idx].available_copies);
    } else {
        printf("Book Club %d could NOT borrow \"%s\" — no copies available. "
               "Meeting without the book.\n",
               id, inventory[book_idx].title);
    }
    pthread_mutex_unlock(&inventory_mutex);

    printf("Book Club %d is now meeting in Room %d%s.\n",
           id, assigned_room,
           borrowed ? " (with book)" : " (without book)");
    sleep(2);  
    
    if (borrowed) {
        pthread_mutex_lock(&inventory_mutex);
        inventory[book_idx].available_copies++;
        printf("Book Club %d returned \"%s\" (copies now: %d)\n",
               id,
               inventory[book_idx].title,
               inventory[book_idx].available_copies);
        pthread_mutex_unlock(&inventory_mutex);
    }

    pthread_mutex_lock(&room_mutex);
    rooms[assigned_room] = 0;
    printf("Book Club %d leaving Room %d\n", id, assigned_room);
    pthread_mutex_unlock(&room_mutex);

    sem_post(&room_sem);

    pthread_exit(NULL);
}

int main(void) {
    pthread_t threads[NUM_GROUPS];
    int       ids[NUM_GROUPS];

    printf("==========================================================\n\n");
    printf(" Welcome to Whispering Pages\n");
    printf(" Saturday Reading Sessions are now Open!\n\n");
    printf("==========================================================\n");
    printf("\nInitial inventory:\n");
    for (int i = 0; i < NUM_BOOKS; i++) {
        printf("  \"%s\" — %d copies available\n",
               inventory[i].title, inventory[i].available_copies);
    }
    printf("----------------------------------------------------------\n\n");

    sem_init(&room_sem,           0, NUM_ROOMS);
    pthread_mutex_init(&room_mutex,      NULL);
    pthread_mutex_init(&inventory_mutex, NULL);

    for (int i = 0; i < NUM_GROUPS; i++) {
        ids[i] = i + 1;
        pthread_create(&threads[i], NULL, bookClub, &ids[i]);
    }

    for (int i = 0; i < NUM_GROUPS; i++) {
        pthread_join(threads[i], NULL);
    }

    sem_destroy(&room_sem);
    pthread_mutex_destroy(&room_mutex);
    pthread_mutex_destroy(&inventory_mutex);


    printf("\nFinal inventory:\n");
    for (int i = 0; i < NUM_BOOKS; i++) {
        printf("  \"%s\" — %d copies available\n",
               inventory[i].title, inventory[i].available_copies);
    }

    printf("\nAll meetings completed successfully.\n");
    printf("\n==========================================================\n\n");
    printf(" The shop is now closing.\n");
    printf(" All books returned and rooms vacated.\n\n");
    printf("==========================================================\n");
    
    return 0;
}

// SPDX-License-Identifier: BSD-3-Clause

#include "ring_buffer.h"
#include <stdlib.h> ///
#include <stdio.h>


int ring_buffer_init(so_ring_buffer_t *ring, size_t cap)
{
	/* TODO: implement ring_buffer_init */

	ring->data = malloc(cap);
	if (ring->data == NULL) {
		perror("malloc_ring");
		exit(1);
	}

	ring->write_pos = 0;
	ring->read_pos = 0;
	ring->len = 0;
	ring->stopped = 0;
	ring->cap = cap;

	pthread_mutex_init(&ring->lock, NULL);

	sem_init(&ring->empty, 0, cap / PKT_SZ);
	sem_init(&ring->full, 0, 0);

	return 0;
}

ssize_t ring_buffer_enqueue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: implement ring_buffer_enqueue */

	sem_wait(&ring->empty);// producer asteapta loc liber
	pthread_mutex_lock(&ring->lock);

	memcpy(ring->data + ring->write_pos, data, size);
	ring->write_pos = (ring->write_pos + PKT_SZ) % ring->cap;
	ring->len++;// nr de pachete-pun un pachet

	pthread_mutex_unlock(&ring->lock);
	sem_post(&ring->full);// anunt consumer ca am elem nou 
						// si se deblocheaza sem_wait

	return size;
}

ssize_t ring_buffer_dequeue(so_ring_buffer_t *ring, void *data, size_t size)
{
	/* TODO: Implement ring_buffer_dequeue */

	sem_wait(&ring->full);// consumer asteapta un elem disponibil
						// daca buffer = gol, consumer doarme aici
	pthread_mutex_lock(&ring->lock);

	// cand producer a terminat (nu mai sunt pachete) & buff e gol
	// toti consumerii trebuie sa se opreasca de tot
	if (ring->len == 0 && ring->stopped) {
		pthread_mutex_unlock(&ring->lock);
		sem_post(&ring->full);// trezeste si alti consumatori, altfel deadlock
		return 0;
	}

	memcpy(data, ring->data + ring->read_pos, size);

	ring->read_pos = (ring->read_pos + PKT_SZ) % ring->cap;
	ring->len--;

	pthread_mutex_unlock(&ring->lock);
	sem_post(&ring->empty);// anunta producer ca e un loc liber

	return size;
}

void ring_buffer_destroy(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_destroy */

	free(ring->data);
	pthread_mutex_destroy(&ring->lock);
	sem_destroy(&ring->empty);
	sem_destroy(&ring->full);
}

void ring_buffer_stop(so_ring_buffer_t *ring)
{
	/* TODO: Implement ring_buffer_stop */

	pthread_mutex_lock(&ring->lock);
	ring->stopped = 1;
	pthread_mutex_unlock(&ring->lock);

	int pkts = ring->cap / PKT_SZ;
	for (int i = 0; i < pkts; i++)
		sem_post(&ring->full);
}

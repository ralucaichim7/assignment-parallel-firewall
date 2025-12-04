// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdlib.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include "log/log.h"

void *consumer_thread(void *arg)
{
	/* TODO: implement consumer thread */
	so_consumer_ctx_t *ctx = arg;

	while (1) {
		char buff[PKT_SZ];
		ssize_t bd = ring_buffer_dequeue(ctx->producer_rb, buff, PKT_SZ);

		if (bd == 0)
			return NULL;// th terminat

		so_packet_t *pkt = (so_packet_t *)buff;

		//procesare paralela
		int action = process_packet(pkt);
		unsigned long hash = packet_hash(pkt);
		unsigned long timest = pkt->hdr.timestamp;

		//ordonez scrierea serial
		pthread_mutex_lock(ctx->order_lock);

		//if (*ctx->next_timestamp == 0)
		//	*ctx->next_timestamp = timest;

		// astept rândul meu bazat pe tichet, NU pe timestamp-ul din pachet
        while (timest != *ctx->next_timestamp) {
            pthread_cond_wait(ctx->order_cond, ctx->order_lock);
        }

		log_info("%s %016lx %lu\n", RES_TO_STR(action), hash, timest);
		(*ctx->next_ticket)++;//N

		//trezesc toate th
		pthread_cond_broadcast(ctx->order_cond);
		pthread_mutex_unlock(ctx->order_lock);
	}
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	FILE *fp = fopen(out_filename, "w");
	if (fp == NULL)
		return -1;

	log_add_fp(fp, LOG_INFO);

	pthread_mutex_t *lock = malloc(sizeof(pthread_mutex_t));
	pthread_cond_t *cond = malloc(sizeof(pthread_cond_t));
	unsigned long *next_ts = malloc(sizeof(unsigned long));

	pthread_mutex_init(lock, NULL);
	pthread_cond_init(cond, NULL);
	*next_ts = 0;

	so_consumer_ctx_t *ctx = calloc(num_consumers, sizeof(so_consumer_ctx_t));
	if (!ctx)
		return -1;

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		ctx[i].producer_rb = rb;

		ctx[i].order_lock = lock;
		ctx[i].order_cond = cond;
		ctx[i].next_timestamp = next_ts;

		pthread_create(&tids[i], NULL, (void *(*)(void *))consumer_thread, &ctx[i]);
	}

	return num_consumers;
}




#if defined(__x86_64__)
#include <immintrin.h>
#endif 

#include <sys/mman.h>
#include <stdint.h>
#include <stdio.h>
#include <fcntl.h>

// MACRO DEINITIONS 

/* Harvester are the consumers of the fiber workload here */
#define NO_OF_HARVESTER (4ULL) 
/* Fiber clients are the producers */
#define NO_OF_FIBER_CLIENTS (1ULL) 
#define NO_OF_OVERFLOW_QUEUE (1ULL)
#define NO_OF_FIB_CLIENT_QUEUES (NO_OF_FIBER_CLIENTS +NO_OF_OVERFLOW_QUEUE )
#define QUEUE_NO 1024ULL
#define QUEUE_MASK (QUEUE_NO - 1ULL )

#define CACHE_LINE (64ULL) 
#define HD_INFERENCE_SZ (CACHE_LINE *2ULL)

struct Fiber {
	/* The free slots available in the function */
	alignas(HD_INFERENCE_SZ) uint64_t m_free_slot_mask ;

	/* The mask of the non empty slots these are producer queue that are killed but thier queue still has work  */
	alignas(HD_INFERENCE_SZ) uint64_t m_non_empty_slots ;

	/* this are the pointers to the queue made at startup time */
	alignas(HD_INFERENCE_SZ) void* m_queue[NO_OF_FIBER_CLIENTS + NO_OF_OVERFLOW_QUEUE ];
};

struct __attribute__((aligned(32))) fiber_data {
	void* (*m_func) (void*); /* the function */
	uint64_t m_reg_1 ; 
	void* m_result_ptr ;
};
/* Fiber queue */
struct Fiber_Queue {
	alignas(HD_INFERENCE_SZ) uint64_t m_producer_idx_  ; 
	alignas(HD_INFERENCE_SZ) uint64_t m_harvester_idx_  ;

};

struct __attribute__((aligned(CACHE_LINE))) fiber_client_local{
	struct Fiber_Queue* m_fiber_queue_;
	void* m_queue_;
	uint64_t m_cached_harvester_idx_ ;
	uint8_t m_draining ;
	uint8_t m_slot_id;
};

struct Harvester {
	void* m_stack ; 
	uint64_t m_stack_pos ; 
	uint64_t m_cached_producer_idx ;
};

// Functions 
int fiber_init(struct Fiber*) ; 
int fiber_deinit(struct Fiber* );

fiber_client ; 
fiber_client_deinit; 
fiber_client_add(); 
fiber_client 

int main(){

	return 0;
}

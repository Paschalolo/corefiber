


#include <assert.h>
#include <emmintrin.h>
#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include <sys/mman.h>
#include <stdatomic.h>
#include <stdint.h>
#include <signal.h>
#include <unistd.h>
#include <stdio.h>
#include <fcntl.h>
#include <pthread.h>
#include <limits.h>
// MACRO DEINITIONS 

/* Harvester are the consumers of the fiber workload here */
#define NO_OF_HARVESTER (4ULL) 
/* Fiber clients are the producers */
#define NO_OF_FIBER_CLIENTS (1ULL) 
#define NO_OF_OVERFLOW_QUEUE (1ULL)
#define NO_OF_FIB_CLIENT_QUEUES (NO_OF_FIBER_CLIENTS +NO_OF_OVERFLOW_QUEUE )

static_assert(NO_OF_FIB_CLIENT_QUEUES < 64 , "cannnot pass 64 ");

#define QUEUE_NO 1024ULL
#define QUEUE_MASK (QUEUE_NO - 1ULL )

#define CACHE_LINE (64ULL) 
#define HD_INFERENCE_SZ (CACHE_LINE *2ULL)

#define BATCH_SZ (8ULL)

/* STACK DEFAUZLT  SIZE 8KB*/
#define STACK_SZ (1ULL << 13ULL)
// ENUM DEFINITIONS 
enum fib_res_msk : uint8_t{
	RES_NOT_READY , 
	RES_READY ,
};

enum fib_init_msk : uint32_t {
	FIB_INIT_REGPGE = 0x00, 
	FIB_INIT_HUGEPAGE = 0x01 ,
	FIB_INIT_HUGEPAGE_2MB = 0x02,
	FIB_INIT_HUGEPAGE_1GB = 0x04,

}; 
/* Fiber queue */
struct Fiber_Queue {
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t)  m_producer_idx_  ;
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t) m_harvester_idx_  ;
	_Atomic(uint64_t) m_harvester_commit_idx ;
};
struct Overflow_Fiber_Queue {
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t)  m_producer_idx_  ;
	_Atomic(uint64_t) m_producer_commit_idx ;
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t) m_harvester_idx_  ;
	_Atomic(uint64_t) m_harvester_commit_idx ;
};

static_assert(sizeof(struct Fiber_Queue) == sizeof(struct Overflow_Fiber_Queue) , "FIber queue and overflow fiber_queue must be the same size ");
struct Fiber {
	/* The free slots available in the function */
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t) m_free_slot_mask ;

	/* The mask of the non empty slots these are producer queue that are killed but thier queue still has work  */
	alignas(HD_INFERENCE_SZ) _Atomic(uint64_t) m_non_empty_slots ;
	
	alignas(HD_INFERENCE_SZ) void* m_queues[NO_OF_FIB_CLIENT_QUEUES];
	pthread_t m_pids[NO_OF_HARVESTER] ; 
	/* this are the pointers to the queue made at startup time */
	struct Fiber_Queue m_fiber_queue[NO_OF_FIB_CLIENT_QUEUES ];
};

struct __attribute__((aligned(32))) fiber_data {
	void* (*m_func) (void*); /* the function */
	uint64_t m_reg_1 ; 
	void* m_result_ptr ;
};

#define QUEUE_SZ (sizeof(struct fiber_data) * QUEUE_NO)
#define TOTAL_QUEUE_SZ ((QUEUE_SZ + 128ULL) * NO_OF_FIB_CLIENT_QUEUES )

struct __attribute__((aligned(CACHE_LINE))) fiber_client_local{
	struct Fiber_Queue* m_fiber_queue_;
	struct Overflow_Fiber_Queue* m_overflow_fiber_queue_;
	void* m_queue_;
	void* m_overflow_queue;
	uint64_t m_cached_harvester_idx_ ;
	uint8_t m_draining ;
	uint8_t m_slot_id;
};


struct Fiber_Result{
	_Atomic(uint8_t) m_mask ; 
	uint64_t m_data ;
};
struct __attribute__((aligned(CACHE_LINE))) Harvester {
	void* m_stack ;
	void* m_base_stack;
	void* m_system_stack; 
	void* m_queues[NO_OF_FIB_CLIENT_QUEUES];
	struct Fiber_Queue* m_fib_queues[NO_OF_FIB_CLIENT_QUEUES];
	uint64_t m_cached_producer_idx ;
	_Atomic(uint64_t)* m_free_mask_ptr;
	_Atomic(uint64_t)* m_non_empty_slots_ptr ;
	// TEMPORARY 
	uint64_t m_free_mask_stored_;
	//----------------
	uint32_t m_iteration_cnt ;
	uint8_t m_cur_id; 
};
/* FOr intilization of harvetsers */
struct hrvst_t{
	_Atomic(uint64_t)* m_free_mask_ptr;
	_Atomic(uint64_t)* m_non_empty_slots_ptr;
	struct Fiber_Queue* fib_queue ; 
	void** m_queues ;
};
// Functions 
int fiber_init(struct Fiber* , uint32_t mask ) ; 
int fiber_deinit(struct Fiber* );

int fiber_client_init(struct fiber_client_local* , struct Fiber*) ; 
int fiber_client_deinit(struct fiber_client_local*); 
int fiber_client_trampoline(struct fiber_client_local* , void* (*func)(void*) , void* arg , void* result_ptr ); 
int fiber_result_join( struct Fiber_Result*); 
int fiber_result_blocking_join(struct Fiber_Result*);

void*  hrvst_init(void* ) ; 
void  hrvst_deinit(int) ;
int hrvst_function(struct Harvester*);

void MY_DEB_ASSERT([[maybe_unused]] void* ptr ,[[maybe_unused]] char* str){
#ifdef DEBUG
	if(ptr == NULL ){
		fprintf(stderr , "%s\n" , str) ;
	}
#endif 
}

int fiber_init(struct Fiber* fib , uint32_t mask  ) {	
	MY_DEB_ASSERT(fib, "Fib inti failure ");
	fib->m_non_empty_slots = 0;
	
	// set up queues for the engine 
	 void* ptr ;
	if(mask & FIB_INIT_HUGEPAGE){
		if(mask & FIB_INIT_HUGEPAGE_1GB) {
		ptr =  mmap(NULL , TOTAL_QUEUE_SZ ,PROT_READ|PROT_WRITE , MAP_PRIVATE | MAP_ANONYMOUS| MAP_HUGE_1GB | MAP_HUGETLB , -1 , 0);
		}else {
		ptr =  mmap(NULL , TOTAL_QUEUE_SZ ,PROT_READ|PROT_WRITE , MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB |  MAP_HUGE_2MB, -1 , 0);
		}
	}else {
		ptr =  mmap(NULL , TOTAL_QUEUE_SZ ,PROT_READ|PROT_WRITE , MAP_PRIVATE | MAP_ANONYMOUS , -1 , 0);
	}
	if(ptr == MAP_FAILED ) {
		return -1 ;
	}
	for(size_t i = 0 ; i < NO_OF_FIB_CLIENT_QUEUES ; i++){
		fib->m_queues[i] = (unsigned char*)ptr + (i * (QUEUE_SZ + 128ULL));
	}
	mlock(ptr, TOTAL_QUEUE_SZ);

	fib->m_free_slot_mask = 0x01ULL ; 
	// intializing the queue
			
	for(size_t i = 0 ; i < NO_OF_FIB_CLIENT_QUEUES ; i++){
		fib->m_fiber_queue[i].m_harvester_idx_ = 0 ; 
		fib->m_fiber_queue[i].m_producer_idx_ = 0 ; 
	}

	// set up harvetsters 
	pthread_t pid ;
	struct hrvst_t h1 ;
	h1.m_free_mask_ptr = &(fib->m_free_slot_mask);
	h1.m_non_empty_slots_ptr = &(fib->m_non_empty_slots);
	h1.m_queues = (void**)&(fib->m_queues[0]);
	h1.fib_queue= &(fib->m_fiber_queue[0]);
	for(size_t i = 0 ; i  < NO_OF_HARVESTER ; i++ ) {
		int ret = pthread_create(&pid , nullptr,&hrvst_init , &h1 );
		if (ret < 0 ) {
			munmap(&(fib->m_queues[0]), TOTAL_QUEUE_SZ);
			return -1 ;
		}
		fib->m_pids[i] = pid ;
	}	
	return 0;
}


int fiber_deinit(struct Fiber* fib){
	for(size_t i = 0 ; i < NO_OF_FIB_CLIENT_QUEUES ; i++ ){
		pthread_kill(fib->m_pids[i] ,SIGUSR1);
	}
	munmap(&(fib->m_queues[0]), TOTAL_QUEUE_SZ);

	return  0 ;
}

int fiber_client_init(struct fiber_client_local* local  , struct Fiber*fib) {
	MY_DEB_ASSERT(local, "FIb client init");
	MY_DEB_ASSERT(fib, "FIb client init");
	// find position
	uint64_t desired ;
	uint64_t cur_slot_msk ;
	uint64_t pos_id ;
	cur_slot_msk = atomic_load_explicit(&(fib->m_free_slot_mask) , memory_order_acquire);
	do{
		size_t pos = (size_t)  __builtin_clzl(cur_slot_msk);
		pos_id = (64ULL - pos ) ;
		 desired = cur_slot_msk | (0x1ULL << pos_id);
		 if(pos == UINT64_MAX ){
			return -1; // max count reached 
		 }
	}while (!atomic_compare_exchange_strong_explicit(&(fib->m_free_slot_mask),&cur_slot_msk, desired , memory_order_release , memory_order_relaxed));

	local->m_slot_id = (uint8_t)pos_id ;
	local->m_fiber_queue_ = &(fib->m_fiber_queue[pos_id]);
	local->m_overflow_fiber_queue_ = (struct Overflow_Fiber_Queue*)&(fib->m_fiber_queue[0]);
	local->m_queue_ = fib->m_queues[pos_id];
	local->m_overflow_queue = &(fib->m_fiber_queue[0]);
	local->m_cached_harvester_idx_ = 0 ;
	local->m_draining = 0 ; 
	return 0;
}

int fiber_client_deinit([[maybe_unused]] struct fiber_client_local* local ){
	return 0;
}
static __attribute__((noinline)) int __synchonize_fiber_queue(struct Fiber_Queue* fib_queue , struct fiber_client_local* local  ){
	auto hrsvt_idx =  atomic_load_explicit(&(fib_queue->m_harvester_idx_) , memory_order_relaxed);
	auto prod_idx = atomic_load_explicit(&(fib_queue->m_producer_idx_) , memory_order_relaxed) ; 
	if((prod_idx != hrsvt_idx) && ((prod_idx & QUEUE_MASK) == (hrsvt_idx & QUEUE_MASK))){
	 return -1;
	}
	local->m_cached_harvester_idx_ = hrsvt_idx ;
	return 0 ;
}


static __attribute__((noinline)) int __try_overflow_queue(struct fiber_client_local* local , void* (*func)(void*) , void* arg , void* result_ptr ){

			// accees overflow buffer if full return -1
			auto overflow_fib_queue =local->m_overflow_fiber_queue_;
			auto of_prod_pos = atomic_load_explicit(&(overflow_fib_queue->m_producer_commit_idx) , memory_order_relaxed) ; 			
			auto of_hrvst_pos = atomic_load_explicit(&(overflow_fib_queue->m_harvester_idx_) , memory_order_relaxed);
			if(of_hrvst_pos != of_prod_pos && (of_hrvst_pos & QUEUE_MASK) == (of_prod_pos & QUEUE_MASK)){
				return -1 ; /* buffer is really full */ 
			}
			
			uint64_t prev_of_prod_pos = atomic_fetch_add_explicit(&(overflow_fib_queue->m_producer_commit_idx) ,1 ,  memory_order_release);

			if (prev_of_prod_pos  >= of_hrvst_pos ) {
				atomic_fetch_sub_explicit(&(overflow_fib_queue->m_producer_idx_),1 ,  memory_order_release);
				return -1 ; /* couldnt write to buffer*/
			}
			prev_of_prod_pos &= QUEUE_MASK ;	
		struct fiber_data* ptr =(struct fiber_data*)((char*)local->m_overflow_queue + (sizeof(struct fiber_data) * prev_of_prod_pos ));
		ptr->m_func = func ;
		ptr->m_reg_1 = (uint64_t)arg ;
		ptr->m_result_ptr = result_ptr ;
		atomic_fetch_add_explicit(&(overflow_fib_queue->m_producer_idx_) ,1 ,  memory_order_release);
		return 0 ;		
}


int fiber_client_trampoline(struct fiber_client_local* local , void* (*func)(void*) , void* arg , void* result_ptr ){
	MY_DEB_ASSERT(local , "Fiber cleint trampoline");
	MY_DEB_ASSERT(arg , "Fiber cleint trampoline");
	struct Fiber_Queue* fiber_queue_ptr = local->m_fiber_queue_ ;
	auto producer_idx = atomic_load_explicit(&(fiber_queue_ptr->m_producer_idx_) ,memory_order_relaxed );
	auto prod_pos = (producer_idx & QUEUE_MASK) ;
	uint64_t cached_harvester = local->m_cached_harvester_idx_ ;
	if(cached_harvester != producer_idx && (cached_harvester & QUEUE_MASK) == prod_pos){
		if( __synchonize_fiber_queue(fiber_queue_ptr , local) == 0 ) {
			prod_pos = (atomic_load_explicit(&(fiber_queue_ptr->m_producer_idx_),memory_order_relaxed) & QUEUE_MASK);
		}else /* Situation in whihc our queue is full and we switch to overflow buffer */{
			return __try_overflow_queue(local,func , arg  , result_ptr);
		}

	}

	struct fiber_data* ptr =(struct fiber_data*)((char*)local->m_queue_ + (sizeof(struct fiber_data) * prod_pos));
	ptr->m_func = func ;
	ptr->m_reg_1 = (uint64_t)arg ;
	ptr->m_result_ptr = result_ptr ;
	((struct Fiber_Result*)(ptr->m_result_ptr))->m_mask = RES_NOT_READY ;
	atomic_fetch_add_explicit(&(fiber_queue_ptr->m_producer_idx_) , 1 , memory_order_release );
	return 0;
} 

int fiber_result_join(struct Fiber_Result* result_ptr ){
	return RES_READY == atomic_load_explicit(&(result_ptr->m_mask), memory_order_relaxed);			
}

int fiber_result_blocking_join( struct Fiber_Result* result_ptr ){
	while(atomic_load_explicit(&(result_ptr->m_mask) , memory_order_relaxed) != RES_READY){
#if defined(__x86_64__) 
	_mm_pause();
#endif 
	}
	return 0;
}


void __attribute__((noinline , cold)) crash_fail(const char* str ){
	fprintf(stderr , "%s" , str );
	_exit(1);
}

static thread_local struct Harvester* hv; 
void*  hrvst_init(void* arg  ) {
	struct hrvst_t* init1 =  (struct hrvst_t*) arg;
	struct sigaction sigact = {0};
	sigact.sa_handler = &hrvst_deinit;
	if(sigaction(SIGUSR1, &sigact , NULL) == - 1) {
		crash_fail("hrvst_inti failed\n"); 
	}
	struct Harvester hrvster ;
	hv = &hrvster ; 
	auto ptr = mmap(NULL , STACK_SZ , PROT_READ | PROT_WRITE , MAP_ANONYMOUS | MAP_PRIVATE , -1 , 0);
	if(ptr == MAP_FAILED) {
		crash_fail("hrvst_inti failed\n"); 
	}
	hrvster.m_base_stack = ptr ;
	hrvster.m_stack = (char*)ptr + (STACK_SZ-1ULL) ;
	hrvster.m_cached_producer_idx = 0 ;
	for(size_t i = 0 ; i < NO_OF_FIB_CLIENT_QUEUES ; i++){
		hrvster.m_queues[i] = init1->m_queues[i];
	}
	for(size_t i = 0 ; i < NO_OF_FIB_CLIENT_QUEUES ; i++){
		hrvster.m_fib_queues[i] = &(init1->fib_queue[i]);
	}
	hrvster.m_free_mask_ptr = init1->m_free_mask_ptr ; 
	hrvster.m_non_empty_slots_ptr = init1->m_non_empty_slots_ptr ;
	hrvster.m_iteration_cnt = 0  ;
	hrvster.m_cur_id = 0 ;


	while(atomic_load_explicit(hrvster.m_free_mask_ptr , memory_order_relaxed) == 0x01){
#if defined (__x86_64__) 
		_mm_pause();
#endif 
	}
	hrvst_function(&hrvster);
	return NULL ;

} 
void  hrvst_deinit(int ){
	munmap(hv->m_base_stack,STACK_SZ);
	pthread_kill(pthread_self(), SIGKILL) ;
}


// custom inline assembly to change stack 
static inline __attribute__((always_inline)) void __swap_stack_begin(void* system_stack_ptr , void*  stack_ptr){
	__asm__ volatile(
			".intel_syntax noprefix\n\t"
			"mov %1 , rsp\n\t"
			"mov rsp , qword[%2]"
			".att_syntax \n\t"
			: 
			: "=r"(system_stack_ptr) , "=r"(stack_ptr)// input registers
			: // clobers 
			);
}

static inline __attribute__((always_inline)) void __swap_stack_end(void* system_stack_ptr ){
	__asm__ volatile (
			".intel_syntax noprefix\n\t"
			"mov rsp , qword[%1]\n\t"
			".att_syntax \n\t"
			:
			: "=r"(system_stack_ptr) 
			:
			);
}
// buffer is full(producer - harvetser ) == BUF_SZ 


int hrvst_function(struct Harvester* hrvt ){

while (true ) {
	// use a round robin fashion
	// if BATCH SIZE HAS FINSHED or has not finshed batch for particular queue
begin : 
	uint64_t free_slot_msk = hrvt->m_free_mask_stored_;
	if(hrvt->m_free_mask_stored_ == 0 ){
		free_slot_msk = atomic_load_explicit(hrvt->m_free_mask_ptr , memory_order_relaxed);
		free_slot_msk >>= 1ULL ;
		hrvt->m_free_mask_stored_ = free_slot_msk ;
	}
	int pos = __builtin_clzl(free_slot_msk );
	pos = 64 - pos ;
	hrvt->m_free_mask_stored_ ^= (0x1ULL << (uint64_t)(pos-1));
	// finshed batch size 

	// extaction of fucntion 
	struct fiber_data* addr = (struct fiber_data*) hrvt->m_queues[(size_t)pos] ;
	struct Fiber_Queue* fib_addr= hrvt->m_fib_queues[(size_t)(pos)] ;
	auto prod_idx = atomic_load_explicit(&(fib_addr->m_producer_idx_) , memory_order_relaxed);
	auto harvester_idx = atomic_load_explicit(&(fib_addr->m_harvester_commit_idx) , memory_order_relaxed);
	// maybe add a little backoff count down
	size_t backoff = 5;
begin2 :
	// safety checks 
	if(prod_idx == harvester_idx || (backoff-- == 0 )) { // this is if queue is empthy 
		goto begin;  
	} 
	uint64_t count_of = (prod_idx - harvester_idx )& QUEUE_MASK ;
	count_of = (count_of < BATCH_SZ) ? count_of : BATCH_SZ ;
	bool success = atomic_compare_exchange_strong_explicit(&(fib_addr->m_harvester_commit_idx) ,&harvester_idx , (harvester_idx + count_of), memory_order_release , memory_order_relaxed );
	
	if(!success){
		goto begin2;
	}
	
	auto final_idx = harvester_idx + count_of;
	auto final_idx_tot = harvester_idx + count_of;
	while (count_of-- ){
		void* reg1 = (void*) addr[(harvester_idx & QUEUE_MASK) ].m_reg_1;
		auto  result_ptr = (struct Fiber_Result* )addr[(harvester_idx * QUEUE_MASK)].m_result_ptr ;
		__swap_stack_begin(&(hrvt->m_system_stack) , hrvt->m_base_stack );
		void* ans = addr[(harvester_idx & QUEUE_MASK)].m_func(reg1);	
		__swap_stack_end(&(hrvt->m_system_stack));
		atomic_fetch_add_explicit(&(hrvt->m_fib_queues[(size_t)pos]->m_harvester_commit_idx) , 1 , memory_order_relaxed);
		result_ptr->m_data = (uint64_t) ans;
		atomic_store_explicit(&(result_ptr->m_mask) ,RES_READY , memory_order_release);
		harvester_idx++  ; 
	}
	// commit after batches are done
	//
	while(!atomic_compare_exchange_strong_explicit(&(fib_addr->m_harvester_idx_) ,&final_idx , final_idx_tot , memory_order_release , memory_order_relaxed)  ){
#if defined(__x86_64__)
		_mm_pause();
#endif

	}
	
}
	return 0 ;
}


int main(){

	return 0;
};

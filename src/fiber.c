
#define _DEFAULT_SOURCE
#define _GNU_SOURCE
#if defined(__x86_64__)
#include <immintrin.h>
#endif 
#include <assert.h>
#include <unistd.h>
#include <signal.h>
#include <sched.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/mman.h>
#include <stdlib.h> 
#include <string.h> 
#include <pthread.h> 
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>

/* Error List*/ 
[[maybe_unused]] constexpr int FIB_ERRFAIL = -1;
/* Enum Definitions */


/* Enum state of FIber state */ 
enum Fib_state_ID : uint8_t {
	FIBST_RUNNING ,
	FIBST_INQUEUE, 
	FIBST_FINSHED 
};
enum Res_Mask : uint8_t{
	RES_NOT_READY = 0x00 , 
	RES_IS_READY = 0x01,
};

enum REQ_MASKS{
	REQ_STATION_WORK_NEEDED,
};
/* enum lh_mask : uint8_t{
	LH_WAITING  = 0x00, 
	LH_READY = 0x01
};*/

/* NEEDED TEMPLATE MACROS*/

#define CACHE_LINE 64ULL
#define HD_DESTRUCTIVE_INF_SZ (CACHE_LINE* 2ULL ) /* Due to agressive prefetchers on modern processor the Alignment for destructive infrence size will be set to the cache line * 2 */

/* Value of number of cores are set at compiile time to chnage this define your own */
#define NO_OF_THREADS 4ULL
#define NO_OF_HARVESTERS (4ULL)

/* NOTE : stack configuration can only get as big as 4GB*/
#define STACK_SIZE_DEFAULT 4ULL * 1024ULL /* 4KB Default configuration */
#define STACK_SIZE (STACK_SIZE_DEFAULT)

/* max number of fiber threads each Harvester can hold */
#define QUEUE_NO 1024ULL

static_assert((QUEUE_NO % 64 == 0 ) , "Must be a mutiple of 64");
#define MASK_QUEUE_NO (QUEUE_NO - 1ULL)
/* Max count of internal buffer fiber threads before flushing 
 * This could be tuned depending on the workload for heavy writing a more higher number 
 * for less frequent writting a smaller number 
 */




/* Struct Defintions */ 

struct spsc_queue{
	
	/* producers write to head*/ 
	alignas(HD_DESTRUCTIVE_INF_SZ) _Atomic(uint64_t) m_producer_  ;

	/* tail is consumed by harvester */
	alignas(HD_DESTRUCTIVE_INF_SZ) _Atomic(uint64_t) m_consumer_ ;
};

/* Register setup function ABI  
 * NOTE : varies per architecture 
 * currently supported x86 and ARM64
 * This implementation does not supports ABI stack calls 
 */

// remove haqve only void* 
struct  registers_func_abi {
	uint64_t m_first_arg_ ; /* void* argumnet */

};

/* Generic function type convertor */
typedef void (*generic_func_t)(void) ;

union func_t {
	void* m_ptr ;
	generic_func_t m_f_ptr ;
};
/* Helps convert functions to void* type*/
#define FUNC_TO_PTR(func) (((union func_t ){.m_f_ptr = (generic_func_t)(func)}).m_ptr)

/* Use template arguments on the payload */
struct ResultPayload{
		_Atomic(uint8_t) m_mask ; 
		/*Temporary data type for testing */ alignas(_Alignof(size_t)) size_t m_data ;
};

struct __attribute__((aligned(HD_DESTRUCTIVE_INF_SZ)))fiber_data{
		void* m_func_ptr ; 
		struct registers_func_abi  m_registers ;
		void* m_result ;
	};

static_assert(sizeof(struct fiber_data) == 128ULL , "size of fiber data is not 128");

#define QUEUE_SIZE (QUEUE_NO * sizeof(struct fiber_data))
#define TOTAL_ALL_QUEUE_SZ ((QUEUE_SIZE + 128ULL) * NO_OF_HARVESTERS)

static_assert((NO_OF_HARVESTERS < 255ULL), "Overflow issue queue can only scale to 255 threads");
/* This simply holds the combo of the queue and the spsc queue */
struct fiber_que_types{
	void* m_queue;
	struct spsc_queue* m_spsc_que ;
};


/* This is a station where work is requested for work stealing */
struct __attribute__((aligned(HD_DESTRUCTIVE_INF_SZ))) Request_station {
	uint8_t m_state_mask ; /* state of reservation station */
	uint64_t m_position ;  
	uint64_t m_size;
	void* m_res_queue;
};


#define REQUEST_STATION_SIZE (sizeof(struct Request_station) * NO_OF_HARVESTERS )
#define TOTAL_REQ_STATION_SZ ((REQUEST_STATION_SIZE + _Alignof(struct Request_station)) * NO_OF_HARVESTERS)
/*Fiber */
struct __attribute__((aligned(HD_DESTRUCTIVE_INF_SZ))) fiber {
	struct fiber_que_types m_queues_typs [NO_OF_HARVESTERS];
	alignas(CACHE_LINE)pthread_t m_pids[NO_OF_HARVESTERS];
	void* m_reservation_station_ ;/* offset to each thread is calculated from here */	
};

/* Harvester contains data of the cores that acts as consumers */
struct __attribute__((aligned(CACHE_LINE))) Harvester{
	// Local section of harvester only available to the Harvester 
	struct spsc_queue* m_queue_info;
	struct Request_station* m_request_st_;
	struct Request_station* m_local_request_st_;
	void* m_queue;
	unsigned char* m_stack ; /* local stack to the harvester */
	size_t m_stack_pos; 

	uint32_t m_prod_idx ; 
	uint32_t m_cons_idx ;
	uint32_t m_rem_idx_;
	uint32_t m_last_index  ;
	uint8_t m_id ; /* the id count of the harvester */
};



struct __attribute__((aligned(CACHE_LINE))) fiber_client_local{
	struct fiber_que_types m_que_type ;
	size_t  m_current_id ;
	void* m_global_request_station;
	uint64_t m_prod_local ;
	uint64_t m_cons_local ;
	uint32_t m_last_idx;
	int16_t m_id ;
};

struct __attribute__((aligned(CACHE_LINE)))lh_t { /* Launch harvester type*/
	void* m_addr ;
	void* m_request_station ;
	struct spsc_queue* m_spsc_queue ;
	int16_t m_core ;
};


/* Function Declerations*/

void  fiber_init(struct fiber* ); 
int fiber_deinit(struct fiber*) ;

/* Fiber client*/
int fiber_client_init(struct fiber_client_local* , struct fiber* );

/* function to flush client local buffer */
int fiber_client_reserve_check() ; /* name could be changed soon */
int fiber_client_deinit(struct fiber_client_local*);

/* Function to set up a fiber data */
int fiber_client_trampoline( struct fiber_client_local* , void*(*func)(void*) ,void* arg ,  struct ResultPayload* result_ptr );
int fiber_result_join(struct ResultPayload* res);

/* This is a blocking operation and will block till the result is ready
 * it is adviced to use  fiber_result_join() to aviod blocking and return immediately 
 * */ 
int fiber_result_blocking_join(struct ResultPayload* res);

/* Harvester functions */
static void* launch_harvester(void* );
void  hrvst_deinit(int);
int hrvst_functions(struct Harvester* ); 
//------------------------------------------------
// HELPER FUNCTIONS 

__attribute__((noinline , cold)) void crash_fail(){
	fprintf(stderr , "Error intilization ") ; 
	_exit(1) ;
}


__attribute__((noinline , cold)) void crash_fail_cpu(){
	fprintf(stderr , "Failed to lock cpu : sorry  ") ; 
	_exit(1) ;
}

/* This is the global id counter */
static _Atomic(int16_t) global_id = 0 ;
uint8_t fiber_client_id_genrator(){
	
	return atomic_fetch_add_explicit(&global_id , 1 , memory_order_acquire);
	
}
// #define DEFINE_HRVST_FUNCTIONS(ResultType , ResDataType)
// random functions 
static __attribute__((always_inline)) inline size_t random_xorshift();

static inline __attribute__((always_inline)) void MY_ASSERT([[maybe_unused]]void* ptr , [[maybe_unused]] const char* debug  ){
	#ifdef DEBUG
		if(!ptr){
			fprintf(stderr , "Assertion failed at :%s \n" , debug );
			exit(1);
		}
	#else 
	#endif 
}

/* FIBER FUNCTIONS */ 
void  fiber_init(struct fiber* fib  ){
	MY_ASSERT(fib, "Error intilization fiber init");
	void*  ptr = mmap(NULL , TOTAL_ALL_QUEUE_SZ , PROT_READ | PROT_WRITE , MAP_ANONYMOUS | MAP_PRIVATE , -1 , 0);
	if(ptr == MAP_FAILED ) {
		crash_fail();
	}
	mlock(ptr , TOTAL_ALL_QUEUE_SZ);
	void* ptr2 = aligned_alloc(_Alignof(struct spsc_queue), ((sizeof(struct spsc_queue) + _Alignof(struct spsc_queue)) * NO_OF_HARVESTERS) );
	if(ptr == nullptr) {
		crash_fail();
	}
	for(size_t i = 0 ; i < NO_OF_HARVESTERS ; i++){
		fib->m_queues_typs[i].m_queue = (((unsigned char* )ptr) + (i * (QUEUE_SIZE  + 128ULL))) ; 
		fib->m_queues_typs[i].m_spsc_que = (struct  spsc_queue*)(((unsigned char*)ptr2) + ((sizeof(struct spsc_queue) + _Alignof(struct spsc_queue)) * i )   );
	}

	/* setting up request station for work stealing */
	ptr = aligned_alloc(_Alignof(struct Request_station), TOTAL_REQ_STATION_SZ);
	if(ptr == nullptr) {
		crash_fail();
	}
	fib->m_reservation_station_ = ptr ;


	pthread_t pid ;
	int ret ;
	pthread_attr_t attr2 ;

	// setting up HArvesters/
	struct lh_t m_arg2 ; 
	for(size_t i = 0 ; i <= (size_t)NO_OF_HARVESTERS ; i++){
		if( pthread_attr_init(&attr2) < 0 ) {
			crash_fail();
		}
		m_arg2.m_addr = (fib->m_queues_typs[i].m_queue) ;
		m_arg2.m_spsc_queue = (fib->m_queues_typs[i].m_spsc_que) ; 
		m_arg2.m_core = (int16_t)i;
		m_arg2.m_request_station = fib->m_reservation_station_ ;
		ret =pthread_create(&pid , &attr2 , &launch_harvester , (void*)&m_arg2);
		if(ret <0 ) crash_fail() ;
		fib->m_pids[i] = pid ;
		pthread_detach(pid);
		pid ^= pid ;
	}

}


int fiber_deinit(struct fiber* fib){
	/* kill all threads first  The SIGUSR1 is a custom signal that will clear used memeory and kill the thread */
	for(size_t i = 0 ; i < NO_OF_HARVESTERS ; i++){
		pthread_kill(fib->m_pids[i],SIGUSR1 );
	}
	MY_ASSERT(fib , "fiber_deinit failed");
	munlock(fib->m_queues_typs[0].m_queue,TOTAL_ALL_QUEUE_SZ );
	munmap(fib->m_queues_typs[0].m_queue,TOTAL_ALL_QUEUE_SZ);
	free(fib->m_queues_typs[0].m_spsc_que );
	free(fib->m_reservation_station_);
	return  0;
}


int fiber_client_init(struct fiber_client_local* local  , struct fiber* fib_){
	MY_ASSERT(local , "fiber_client_init"); 
	MY_ASSERT(fib_ , "fiber_client_init ");
	uint8_t id = fiber_client_id_genrator();
	local->m_last_idx = 0;
	local->m_global_request_station = fib_->m_reservation_station_;
	local->m_prod_local = 0 ; 
	local->m_cons_local = 0 ; 
	if(id >= NO_OF_HARVESTERS){
		local->m_id = -1 ;	
	}
	if(local->m_id != -1){
		local->m_que_type.m_queue = fib_->m_queues_typs[id].m_queue;
		local->m_que_type.m_spsc_que = fib_->m_queues_typs[id].m_spsc_que;
	}else{
		local->m_que_type.m_queue = NULL;
		local->m_que_type.m_spsc_que = NULL;
	}
	return 0;
}

int fiber_client_deinit(struct fiber_client_local* local){
	MY_ASSERT(local, "fiber_client_deinit")	; 
	return 0 ;
}

/* this recliams space on the spsc queue */
int64_t  fiber_client_recoupe(struct fiber_client_local* client ){
	if(client->m_id != -1){
		uint64_t prod_ = atomic_load_explicit(&(client->m_que_type.m_spsc_que->m_producer_) ,memory_order_relaxed );
		uint64_t cons_ = atomic_load_explicit(&(client->m_que_type.m_spsc_que->m_consumer_) ,memory_order_relaxed );
		if(((prod_ & MASK_QUEUE_NO) == (cons_ & MASK_QUEUE_NO)) && (prod_ != cons_ ))/* if full unlikely */{
			return -2; 
		}else {
			client->m_cons_local = cons_ ; 
			client->m_prod_local = prod_ ;
		}	
	}else {
		size_t id  = random_xorshift() % NO_OF_HARVESTERS;
		// put work request in reservation station 
		//struct Request_station* req_station =(struct Request_station*)((char*)client->m_global_request_station +( id *  (REQUEST_STATION_SIZE + _Alignof(struct Request_station) )));
		return 0;

	}
	return -1;
}

int fiber_client_trampoline( struct fiber_client_local* local  , void*(*func)(void*) , void* arg , struct ResultPayload* result_ptr ){
	if(!local)return -1;
	uint32_t pos_int_buf = local->m_internal_buf_cnt;
	struct fiber_data* local_buf_ptr = (struct fiber_data*)local->m_local_copy_buf ;
	if(pos_int_buf == LOCAL_BUF_MAX_CNT ){
		__fiber__flush_and_get_local_queue_synchronization_(local);
	}
	local_buf_ptr[pos_int_buf].m_func_addr = func ; 
	local_buf_ptr[pos_int_buf].m_registers.rdi = (size_t) arg;
	local_buf_ptr[pos_int_buf].m_result = (void*) result_ptr;
	local_buf_ptr[pos_int_buf].m_mask = FIBST_INQUEUE ;
	local->m_internal_buf_cnt++;
	return 0;
}

int fiber_result_join(struct ResultPayload* res){
	uint8_t mask = atomic_load_explicit(&(res->m_mask) , memory_order_relaxed);
	return (mask == RES_IS_READY);  
}

static thread_local struct Harvester* ptr_local_harvester;
static void* launch_harvester(void* arg){
	if(!arg) return NULL ;
	struct Harvester local_harvester ;
	ptr_local_harvester = &local_harvester;
	struct sigaction sig  = {0};

	sig.sa_handler = &hrvst_deinit;
	if(sigaction(SIGUSR1,&sig, NULL ) == -1){
		crash_fail();
	}
	auto args = (struct lh_t*)arg;
	int ret ;
	cpu_set_t cpu_set ;
	CPU_ZERO(&cpu_set); 
	
	CPU_SET(args->m_core, &cpu_set);
	pthread_t pid = pthread_self();
	*args->m_pids = pid ;
// #define DEFINE_HRVST_FUNCTIONS(ResultType , ResDataType)
	// lock core
	ret =  pthread_setaffinity_np(pid , sizeof(cpu_set_t) , &cpu_set);

	if(ret != 0 ){
		crash_fail_cpu();	
	}
	local_harvester.m_queue_info = args->m_info;
	/*set up stack */ 
	/* stack default to 64KB*/
	auto ptr = mmap(NULL , STACK_SIZE , PROT_READ| PROT_WRITE , MAP_ANONYMOUS | MAP_PRIVATE , -1 , 0 );
	if(ptr == MAP_FAILED) {
		crash_fail();
	}
	local_harvester.m_stack = ptr ;
	ret = mlock(ptr , STACK_SIZE);
	if(ret == -1){
		crash_fail();
	}
	// Perfrom hot looping here 
	// lock memery
	ret = mlock(args->m_addr , QUEUE_SIZE);
	if(ret == -1){
		crash_fail();
	}
	// Perfrom hot looping here 
	local_harvester.m_queue = args->m_addr ; 
	/*Set up local copy buffer */
	ptr = mmap(NULL ,LOCAL_BUF_SZ , PROT_READ| PROT_WRITE , MAP_ANONYMOUS | MAP_PRIVATE , -1 , 0 );
	if(ptr == MAP_FAILED) {
		crash_fail();
	}
	if(ptr == MAP_FAILED){crash_fail();}
	local_harvester.m_local_copy_buf = ptr;
	local_harvester.m_stack_pos = (uint64_t)STACK_SIZE;  
	local_harvester.m_tail_idx= 0 ; 
	local_harvester.m_head_idx = 0 ; 
	local_harvester.m_tail_rem_idx = 0 ;
	local_harvester.mask = 0x00 ;

	while(true){}	
	return NULL ;
}

// This si signal to kill the Harvester threads
void  hrvst_deinit(int){
	auto ptr_stack = ptr_local_harvester->m_stack;
	auto ptr_local =ptr_local_harvester->m_local_copy_buf ; 
	munlock(ptr_stack , STACK_SIZE);
	munlock(ptr_local , LOCAL_BUF_SZ);
	munmap(ptr_stack , STACK_SIZE) ;
	munmap(ptr_local,LOCAL_BUF_SZ );
	pthread_kill(pthread_self(), SIGKILL);
}
/* function fills the local consumer count from the global consumer count 
 * It will check if queue is full or empty and returns results based on the state of the queue 
 *  is returned on pass and -1 for error other functions for more serious cases 
 * */
static __attribute__((noinline)) int __hrvst_fill_local_harvester_queue();


int hrvst_functions(struct Harvester* hrv){
	if(hrv->m_tail_rem_idx == 0 ){
		__hrvst_fill_local_harvester_queue();
		// possible return -1
	}
	auto queue_ptr =  
	auto tail = hrv->m_tail_idx;
	auto stack_ptr = hrv->m_stack;
	auto stk_pos = hrv->m_stack_pos ;
	struct fiber_data* ptr = (struct fiber_data*)(hrv->m_queue);
	void*  first_arg = (void*)(ptr[tail].m_registers.rdi) ;
	if(/*change*/ first_arg == NULL){/*check if mask is fresh runnign*/
		atomic_store_explicit(&( ((struct ResultPayload*)(ptr[tail].m_result))->m_mask) ,FIBST_RUNNING , memory_order_release );
		void* res = ptr[tail].m_func_addr(first_arg);
		((struct ResultPayload*)(ptr[tail].m_result))->m_data = (size_t)res;
		atomic_store_explicit(&( ((struct ResultPayload*)(ptr[tail].m_result))->m_mask) ,FIBST_FINSHED , memory_order_release );
		hrv->m_tail_rem_idx--;
		return 0;
	}else if ((size_t)first_arg == 90)/* this si for yielkded function resuming */{
	}
		return 0;
} 

int main(){

	return 0;
}

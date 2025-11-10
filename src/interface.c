#include "interface.h"
#include "uthash.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct my_struct {
  char key[16];
  struct mr_out_kv val;
  UT_hash_handle hh;
};
struct my_struct *hash_table = NULL;
struct my_struct *reduce_table = NULL;

typedef struct {
  size_t start_idx;
  size_t end_idx;
} WorkerArgs;

typedef void (*Mapper)(const struct mr_in_kv *);
typedef void (*Reducer)(const struct mr_out_kv *);

Mapper _mapper;
Reducer _reducer;
pthread_mutex_t mapper_lock;
pthread_mutex_t reducer_lock;

const struct mr_input *inp;
struct my_struct **reduce_items;

int sort_by_key(const void *cmp1, const void *cmp2) {
  const struct my_struct *a = (const struct my_struct *)cmp1;
  const struct my_struct *b = (const struct my_struct *)cmp2;

  return strcmp(a->key, b->key);
}

void *mapper_worker(void *arg) {
  WorkerArgs *_args = (WorkerArgs *)arg;

  for (size_t i = _args->start_idx; i < _args->end_idx; i++) {
    struct mr_in_kv kv = inp->kv_lst[i];
    _mapper(&kv);
  }

  return NULL;
}

void *reducer_worker(void *arg) {
  WorkerArgs *_args = (WorkerArgs *)arg;

  for (size_t i = _args->start_idx; i < _args->end_idx; i++) {
    _reducer(&reduce_items[i]->val);
  }

  return NULL;
}

int mr_exec(const struct mr_input *input, void (*map)(const struct mr_in_kv *),
            size_t mapper_count, void (*reduce)(const struct mr_out_kv *),
            size_t reducer_count, struct mr_output *output) {

  printf("mr_exec mappers = %zu, reducers = %zu\n", mapper_count,
         reducer_count);

  inp = input;
  _mapper = map;
  _reducer = reduce;

  pthread_mutex_init(&mapper_lock, NULL);
  pthread_mutex_init(&reducer_lock, NULL);

  pthread_t m_threads[mapper_count];
  WorkerArgs m_args[mapper_count];
  size_t m_part_size = input->count / mapper_count;

  for (size_t i = 0; i < mapper_count; i++) {

    m_args[i].start_idx = i * m_part_size;
    if (i == mapper_count - 1) {
      m_args[i].end_idx = input->count;
    } else {
      m_args[i].end_idx = m_args[i].start_idx + m_part_size;
    }

    pthread_create(&m_threads[i], NULL, mapper_worker, &m_args[i]);
  }

  for (size_t i = 0; i < mapper_count; i++) {
    pthread_join(m_threads[i], NULL);
  }

  struct my_struct *curr_obj, *tmp;

  pthread_t r_threads[reducer_count];
  WorkerArgs r_args[reducer_count];
  size_t r_item_count = HASH_COUNT(hash_table);
  size_t r_part_size = r_item_count / reducer_count;
  reduce_items = malloc(r_item_count * sizeof(struct my_struct));

  size_t i = 0;
  HASH_ITER(hh, hash_table, curr_obj, tmp) { reduce_items[i++] = curr_obj; }

  for (size_t i = 0; i < reducer_count; i++) {
    r_args[i].start_idx = i * r_part_size;
    if (i == reducer_count - 1) {
      r_args[i].end_idx = r_item_count;
    } else {
      r_args[i].end_idx = r_args[i].start_idx + r_part_size;
    }

    pthread_create(&r_threads[i], NULL, reducer_worker, &r_args[i]);
  }

  for (size_t i = 0; i < reducer_count; i++) {
    pthread_join(r_threads[i], NULL);
  }

  HASH_ITER(hh, hash_table, curr_obj, tmp) {
    HASH_DEL(hash_table, curr_obj);
    free(curr_obj->val.value);
    curr_obj->val.value = NULL;
    free(curr_obj);
  }

  output->count = HASH_COUNT(reduce_table);
  printf("output count = %zu\n", output->count);
  output->kv_lst =
      (struct mr_out_kv *)malloc(sizeof(struct mr_out_kv) * output->count);
  size_t idx = 0;

  HASH_SORT(reduce_table, sort_by_key);

  HASH_ITER(hh, reduce_table, curr_obj, tmp) {
    output->kv_lst[idx++] = curr_obj->val;
  }

  HASH_ITER(hh, reduce_table, curr_obj, tmp) {
    HASH_DEL(reduce_table, curr_obj);
  }

  return 0;
}

int mr_emit_i(const char *k, const char *value) {

  // printf("emit_i key = %s, value = %s\n", k, value);

  pthread_mutex_lock(&mapper_lock);

  struct my_struct *s;
  HASH_FIND_STR(hash_table, k, s);
  if (s == NULL) {
    s = (struct my_struct *)malloc(sizeof(struct my_struct));
    strcpy(s->key, k);
    strcpy(s->val.key, k);
    HASH_ADD_STR(hash_table, key, s);
    s->val.value = NULL;
    s->val.count = 0;
  }

  size_t value_array_size = (s->val.count + 1) * sizeof(char[MAX_VALUE_SIZE]);
  void *temp = realloc(s->val.value, value_array_size);

  s->val.value = temp;
  snprintf(s->val.value[s->val.count], MAX_VALUE_SIZE, "%s", value);
  s->val.count++;

  pthread_mutex_unlock(&mapper_lock);
  return 0;
}

int mr_emit_f(const char *k, const char *value) {

  // printf("emit_f key = %s, value = %s\n", k, value);

  pthread_mutex_lock(&reducer_lock);

  struct my_struct *s;
  HASH_FIND_STR(reduce_table, k, s);
  if (s == NULL) {
    s = (struct my_struct *)malloc(sizeof(struct my_struct));
    strcpy(s->key, k);
    strcpy(s->val.key, k);
    HASH_ADD_STR(reduce_table, key, s);
    s->val.value = NULL;
    s->val.count = 0;
  }

  size_t value_array_size = (s->val.count + 1) * sizeof(char[MAX_VALUE_SIZE]);
  void *temp = realloc(s->val.value, value_array_size);

  s->val.value = temp;
  snprintf(s->val.value[s->val.count], MAX_VALUE_SIZE, "%s", value);
  s->val.count++;
  pthread_mutex_unlock(&reducer_lock);
  return 0;
}

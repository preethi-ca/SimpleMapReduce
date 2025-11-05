#include "interface.h"
#include "uthash.h"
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

int sort_by_key(const void *cmp1, const void *cmp2) {
  const struct my_struct *a = (const struct my_struct *)cmp1;
  const struct my_struct *b = (const struct my_struct *)cmp2;

  return strcmp(a->key, b->key);
}

int mr_exec(const struct mr_input *input, void (*map)(const struct mr_in_kv *),
            size_t mapper_count, void (*reduce)(const struct mr_out_kv *),
            size_t reducer_count, struct mr_output *output) {

  printf("mr_exec mappers = %zu, reducers = %zu\n", mapper_count,
         reducer_count);
  for (size_t i = 0; i < input->count; i++) {
    struct mr_in_kv kv = input->kv_lst[i];
    map(&kv);
  }

  struct my_struct *curr_obj;
  struct my_struct *tmp;

  HASH_ITER(hh, hash_table, curr_obj, tmp) { reduce(&curr_obj->val); }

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

  printf("emit_i key = %s, value = %s\n", k, value);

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
  return 0;
}

int mr_emit_f(const char *k, const char *value) {

  printf("emit_f key = %s, value = %s\n", k, value);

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
  return 0;
}

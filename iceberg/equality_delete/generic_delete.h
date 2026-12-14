#pragma once

#include <memory>
#include <utility>
#include <vector>

#include "arrow/status.h"
#include "iceberg/equality_delete/delete.h"
#include "iceberg/equality_delete/utils.h"

namespace iceberg {

class GenericDeleteKey {
 public:
  GenericDeleteKey(const std::vector<std::shared_ptr<arrow::Array>>& arrays, int row,
                   const std::shared_ptr<MemoryState>& shared_state);

  inline bool operator==(const GenericDeleteKey& other) const {
    return size_ == other.size_ && std::memcmp(data_.get(), other.data_.get(), size_) == 0;
  }

  template <typename H>
  friend H AbslHashValue(H h, const GenericDeleteKey& key) {
    return H::combine(std::move(h), std::string_view(reinterpret_cast<const char*>(key.data_.get()), key.size_));
  }

 private:
  std::shared_ptr<uint8_t[]> data_;
  size_t size_;
};

class GenericEqualityDelete : public EqualityDelete {
 public:
  explicit GenericEqualityDelete(const std::shared_ptr<MemoryState>& shared_state)
      : values_(shared_state), shared_state_(shared_state) {}

  arrow::Status Add(const std::vector<std::shared_ptr<arrow::Array>>& arrays, uint64_t rows_count,
                    Layer delete_layer) override;

  size_t Size() const override;

  bool IsDeleted(const std::vector<std::shared_ptr<arrow::Array>>& arrays, uint64_t row,
                 Layer data_layer) const override;

 private:
  safe::FlatHashMap<GenericDeleteKey, Layer> values_;
  std::shared_ptr<MemoryState> shared_state_;
};

}  // namespace iceberg

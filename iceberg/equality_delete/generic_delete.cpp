#include "iceberg/equality_delete/generic_delete.h"

#include <limits>
#include <utility>

#include "arrow/array.h"
#include "iceberg/equality_delete/utils.h"

namespace iceberg {

namespace {
using ValueLength = uint64_t;

size_t GetWidth(const std::shared_ptr<arrow::Array>& array, int row) {
  switch (array->type_id()) {
    case arrow::Type::BOOL:
      return sizeof(bool);
    case arrow::Type::STRING:
      return sizeof(ValueLength) + static_cast<const arrow::StringArray*>(array.get())->GetView(row).size();
    case arrow::Type::BINARY:
      return sizeof(ValueLength) + static_cast<const arrow::BinaryArray*>(array.get())->GetView(row).size();
    case arrow::Type::LARGE_STRING:
      return sizeof(ValueLength) + static_cast<const arrow::LargeStringArray*>(array.get())->GetView(row).size();
    case arrow::Type::LARGE_BINARY:
      return sizeof(ValueLength) + static_cast<const arrow::LargeBinaryArray*>(array.get())->GetView(row).size();
    case arrow::Type::FIXED_SIZE_BINARY:
    case arrow::Type::DECIMAL128:
      return sizeof(ValueLength) + array->type()->byte_width();
    default:
      const auto width = array->type()->byte_width();
      if (width == -1) {
        throw arrow::Status::NotImplemented("GetWidth: unexpected type");
      }
      return width;
  }
}

// clang-format off
template <typename T>
size_t WritePrimitiveToData(const T value, uint8_t* data)
requires(std::is_arithmetic_v<T>) {
  std::memcpy(data, &value, sizeof(value));
  return sizeof(value);
}
// clang-format on

size_t WriteStringViewToData(std::string_view value, uint8_t* data) {
  const ValueLength sz = value.size();
  std::memcpy(data, &sz, sizeof(sz));
  std::memcpy(data + sizeof(sz), value.data(), value.size());
  return sizeof(sz) + value.size();
}

size_t WriteToData(const std::shared_ptr<arrow::Array>& array, int row, uint8_t* data) {
  switch (array->type_id()) {
    case arrow::Type::BOOL:
      return WritePrimitiveToData(static_cast<const arrow::BooleanArray*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::INT8:
      return WritePrimitiveToData(static_cast<const arrow::Int8Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::INT16:
      return WritePrimitiveToData(static_cast<const arrow::Int16Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::INT32:
      return WritePrimitiveToData(static_cast<const arrow::Int32Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::INT64:
      return WritePrimitiveToData(static_cast<const arrow::Int64Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::FLOAT:
      return WritePrimitiveToData(static_cast<const arrow::FloatArray*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::DOUBLE:
      return WritePrimitiveToData(static_cast<const arrow::DoubleArray*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::STRING:
      return WriteStringViewToData(static_cast<const arrow::StringArray*>(array.get())->GetView(row), data);
    case arrow::Type::BINARY:
      return WriteStringViewToData(static_cast<const arrow::BinaryArray*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::LARGE_STRING:
      return WriteStringViewToData(static_cast<const arrow::LargeStringArray*>(array.get())->GetView(row), data);
    case arrow::Type::LARGE_BINARY:
      return WriteStringViewToData(static_cast<const arrow::LargeBinaryArray*>(array.get())->GetView(row), data);
    case arrow::Type::FIXED_SIZE_BINARY:
      return WriteStringViewToData(static_cast<const arrow::FixedSizeBinaryArray*>(array.get())->GetView(row), data);
      break;

    case arrow::Type::DATE32:
      return WritePrimitiveToData(static_cast<const arrow::Date32Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::TIME64:
      return WritePrimitiveToData(static_cast<const arrow::Time64Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::TIMESTAMP:
      return WritePrimitiveToData(static_cast<const arrow::TimestampArray*>(array.get())->GetView(row), data);
      break;

    case arrow::Type::DECIMAL128:
      return WriteStringViewToData(static_cast<const arrow::Decimal128Array*>(array.get())->GetView(row), data);
      break;
    case arrow::Type::LIST:
      return WriteStringViewToData(static_cast<const arrow::ListArray*>(array.get())->value_slice(row)->ToString(),
                                   data);
      break;
    default:
      throw arrow::Status::ExecutionError("WriteToData: unexpected type");
  }
}

}  // namespace

// TODO(gmusya): speed up this
GenericDeleteKey::GenericDeleteKey(const std::vector<std::shared_ptr<arrow::Array>>& arrays, int row,
                                   const std::shared_ptr<MemoryState>& shared_state) {
  uint64_t null_bitmask = 0;
  size_ = sizeof(null_bitmask);
  for (uint64_t i = 0; i < arrays.size(); ++i) {
    const auto& array = arrays[i];
    if (array->IsNull(row)) {
      null_bitmask |= (1ull << i);
    } else {
      const auto width = GetWidth(array, row);
      if (width > std::numeric_limits<size_t>::max() - size_) {
        throw arrow::Status::CapacityError("Equality delete key size overflow");
      }
      size_ += width;
    }
  }
  shared_state->CheckLimitsBeforeAllocation(size_);
  auto buffer = std::make_unique_for_overwrite<uint8_t[]>(size_);
  shared_state->AllocateArray<uint8_t>(size_);
  data_ = std::shared_ptr<uint8_t[]>(buffer.release(), [shared_state, size = size_](uint8_t* bytes) {
    delete[] bytes;
    shared_state->DeallocateArray<uint8_t>(size);
  });
  uint8_t* data = data_.get();
  size_t first_unused_ = WritePrimitiveToData(null_bitmask, data);
  for (uint64_t i = 0; i < arrays.size(); ++i) {
    const auto& array = arrays[i];
    if (array->IsNull(row)) {
      continue;
    }
    first_unused_ += WriteToData(array, row, data + first_unused_);
  }
}

arrow::Status GenericEqualityDelete::Add(const std::vector<std::shared_ptr<arrow::Array>>& arrays, uint64_t rows_count,
                                         Layer delete_layer) {
  if (arrays.size() > 64) {
    throw arrow::Status::NotImplemented("GenericEqualityDelete is not implemented for more than 64 columns");
  }
  for (uint64_t row = 0; row < rows_count; ++row) {
    safe::UpdateMax(values_, GenericDeleteKey(arrays, row, shared_state_), delete_layer);
  }
  return arrow::Status::OK();
}

bool GenericEqualityDelete::IsDeleted(const std::vector<std::shared_ptr<arrow::Array>>& arrays, uint64_t row,
                                      Layer data_layer) const {
  auto key = GenericDeleteKey(arrays, row, shared_state_);
  std::optional<Layer> delete_layer = values_.Get(key);
  return delete_layer && *delete_layer >= data_layer;
}

size_t GenericEqualityDelete::Size() const { return values_.Size(); }

}  // namespace iceberg

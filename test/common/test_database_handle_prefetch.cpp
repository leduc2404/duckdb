#include "catch.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/file_buffer.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/prefetched_file_data.hpp"
#include "duckdb/common/virtual_file_system.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/database_handle.hpp"
#include "duckdb/storage/magic_bytes.hpp"
#include "duckdb/storage/single_file_block_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "test_helpers.hpp"

#include <cstring>

using namespace duckdb;

namespace {

class NonDiskPrefetchLocalFileSystem : public LocalFileSystem {
public:
	string GetName() const override {
		return "NonDiskPrefetchLocalFileSystem";
	}

	bool OnDiskFile(FileHandle &) override {
		return false;
	}
};

string ReadHeadersViaHandle(Context &context, BlockAllocator &allocator, const DatabaseHandle &handle) {
	static constexpr idx_t HEADER_COUNT = 3;
	const idx_t user_size = Storage::FILE_HEADER_SIZE - Storage::DEFAULT_BLOCK_HEADER_SIZE;
	FileBuffer buffer(allocator, FileBufferType::MANAGED_BUFFER, user_size, Storage::DEFAULT_BLOCK_HEADER_SIZE);
	REQUIRE(buffer.AllocSize() == Storage::FILE_HEADER_SIZE);

	string result;
	result.reserve(HEADER_COUNT * Storage::FILE_HEADER_SIZE);
	for (idx_t idx = 0; idx < HEADER_COUNT; idx++) {
		handle.Read(context, buffer, idx * Storage::FILE_HEADER_SIZE);
		result.append(const_char_ptr_cast(buffer.InternalBuffer()), Storage::FILE_HEADER_SIZE);
	}
	return result;
}

string ReadHeadersDirectly(Context &context, FileSystem &fs, const string &path) {
	static constexpr idx_t TOTAL_HEADER_SIZE = 3 * Storage::FILE_HEADER_SIZE;
	string result(TOTAL_HEADER_SIZE, '\0');
	auto fh = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	REQUIRE(fh);
	fh->Read(context, &result[0], TOTAL_HEADER_SIZE, 0);
	return result;
}

} // namespace

TEST_CASE("DatabaseHandle ignores unlocked prefetched header for on-disk files", "[storage][common]") {
	static constexpr idx_t TOTAL_HEADER_SIZE = 3 * Storage::FILE_HEADER_SIZE;
	const string db_path = TestCreatePath("database_handle_prefetch.db");
	DeleteDatabase(db_path);

	// 1. Create initial database state on disk.
	{
		DuckDB initial_db(db_path);
		Connection con(initial_db);
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t (who VARCHAR);"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT;"));
	}

	DuckDB host_db(nullptr);
	Connection host_con(host_db);
	auto &fs = FileSystem::GetFileSystem(*host_con.context);

	// 2. Capture the unlocked pre-open header snapshot (same as DatabaseManager::GetDatabaseType).
	PrefetchedFileData stale_prefetch;
	REQUIRE(MagicBytes::CheckMagicBytes(*host_con.context, fs, db_path, &stale_prefetch) == DataFileType::DUCKDB_FILE);
	REQUIRE(stale_prefetch.HasHeader());
	REQUIRE(stale_prefetch.header->size() == TOTAL_HEADER_SIZE);

	// 3. Another writer commits and checkpoints before the first opener acquires the lock.
	{
		DuckDB writer_db(db_path);
		Connection con(writer_db);
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES ('B');"));
		REQUIRE_NO_FAIL(con.Query("CHECKPOINT;"));
	}

	const string current_headers = ReadHeadersDirectly(*host_con.context, fs, db_path);
	REQUIRE(current_headers != *stale_prefetch.header);

	host_con.BeginTransaction();
	auto &host_attached = Catalog::GetCatalog(*host_con.context, INVALID_CATALOG).GetAttached();
	auto &host_allocator = BlockAllocator::Get(*host_db.instance);

	// 4. On-disk opens (both read-write and read-only) must re-read headers under the lock.
	for (const bool read_only : {false, true}) {
		StorageManagerOptions options;
		options.read_only = read_only;
		options.prefetched = stale_prefetch;
		auto db_handle = DatabaseHandle::Open(*host_con.context, host_attached, db_path, options,
		                                      DatabaseOpenMode::OPEN_EXISTING_FILE);
		REQUIRE(db_handle->OnDiskFile());
		REQUIRE(ReadHeadersViaHandle(*host_con.context, host_allocator, *db_handle) == current_headers);
	}
	host_con.Commit();

	// 5. Non-disk (remote) handles keep reusing the prefetched header to avoid extra round-trips.
	DBConfig remote_config;
	remote_config.file_system = make_uniq<VirtualFileSystem>(make_uniq<NonDiskPrefetchLocalFileSystem>());
	DuckDB remote_db(nullptr, &remote_config);
	Connection remote_con(remote_db);
	remote_con.BeginTransaction();
	auto &remote_attached = Catalog::GetCatalog(*remote_con.context, INVALID_CATALOG).GetAttached();
	auto &remote_allocator = BlockAllocator::Get(*remote_db.instance);
	{
		StorageManagerOptions options;
		options.read_only = true;
		options.prefetched = stale_prefetch;
		auto db_handle = DatabaseHandle::Open(*remote_con.context, remote_attached, db_path, options,
		                                      DatabaseOpenMode::OPEN_EXISTING_FILE);
		REQUIRE(!db_handle->OnDiskFile());
		REQUIRE(ReadHeadersViaHandle(*remote_con.context, remote_allocator, *db_handle) == *stale_prefetch.header);
	}
	remote_con.Commit();

	// 6. On-disk CheckMagicBytes must also inspect the locked file instead of trusting stale_prefetch.
	{
		auto fh = fs.OpenFile(db_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_READ);
		REQUIRE(fh);
		static constexpr char BAD_MAGIC[4] = {'B', 'A', 'D', '!'};
		fh->Write(*host_con.context, const_cast<char *>(BAD_MAGIC), sizeof(BAD_MAGIC), MainHeader::MAGIC_BYTE_OFFSET);
	}
	host_con.BeginTransaction();
	{
		StorageManagerOptions options;
		options.read_only = true;
		options.prefetched = stale_prefetch;
		auto db_handle = DatabaseHandle::Open(*host_con.context, host_attached, db_path, options,
		                                      DatabaseOpenMode::OPEN_EXISTING_FILE);
		REQUIRE_THROWS(db_handle->CheckMagicBytes(*host_con.context));
	}
	host_con.Commit();

	DeleteDatabase(db_path);
}

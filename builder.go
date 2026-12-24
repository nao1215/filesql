package filesql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"

	"github.com/nao1215/filesql/dialect"
)

// DBBuilder configures and creates database connections from various data sources.
//
// Basic usage:
//
//	db, err := filesql.NewBuilder().
//		AddPath("data.csv").
//		AddPath("users.tsv").
//		Open(ctx)
//	if err != nil {
//		return err
//	}
//	defer db.Close()
//
// Supports:
//   - File paths (AddPath)
//   - Embedded filesystems (AddFS)
//   - io.Reader streams (AddReader)
//   - Auto-save functionality (EnableAutoSave)
//   - Read-only mode (OpenReadOnly)
//
// A builder can be added to and opened again: the next load reads what it holds
// then, including the sources and the options given since the last one. The
// exception is a reader handed to AddReader: a stream is read once, so a second
// load meets it exhausted and fails. A path and a filesystem are read again.
type DBBuilder struct {
	// paths contains regular file paths
	paths []string
	// filesystems contains fs.FS instances
	filesystems []fs.FS
	// readers contains reader configurations
	readers []readerInput
	// derivedReaders holds the readers a build opened for every AddFS
	// filesystem. They are kept apart from readers, which is the caller's own
	// list, so a second build derives them again rather than adding a second
	// copy to what the first one left behind.
	derivedReaders []readerInput
	// collectedPaths contains all paths the validation collected
	collectedPaths []string
	// autoSaveConfig contains auto-save settings
	autoSaveConfig *autoSaveConfig
	// sqlDialect is the SQL dialect accepted for queries against the opened
	// database. Loading always uses SQLite regardless of this setting. The zero
	// value ("") is treated as dialect.SQLite (no translation).
	sqlDialect dialect.Dialect
	// gate is the queue the returned handle's transactions and statements wait
	// in, shared by every connection of every handle this build hands out.
	gate *txGate
	// memDSN is the shared-cache in-memory DSN of the database created by
	// createInMemoryDatabase, used by the dialect connector.
	memDSN string
	// defaultChunkSize is the default chunk size for reading large files (10MB)
	defaultChunkSize int
	// excelSheetPolicy decides which sheets of a workbook this builder loads.
	// The zero value is ExcelSheetPolicyAll. It is mirrored onto the stream
	// processor, which is what the per-source load paths read, the same way the
	// chunk size is.
	excelSheetPolicy ExcelSheetPolicy
	// logger is the logger instance for internal logging
	logger *slog.Logger
	// built records that build has run and succeeded, so the terminal methods
	// can validate on their own without repeating work already done. Every
	// method that changes what the builder holds clears it, since what a build
	// derived describes the builder as it was.
	built bool

	// Internal processors for handling different responsibilities
	validator       *validator
	fileProcessor   *fileProcessor
	streamProcessor *streamProcessor
}

// readerInput represents configuration for reading from io.Reader
type readerInput struct {
	// reader is the data source
	reader io.Reader
	// tableName is the name of the table to create
	tableName string
	// fileType specifies the file format using domain/model types
	fileType FileType
	// compression is the codec wrapping the reader, CompressionNone when the
	// bytes are already the format.
	compression CompressionType
	// closer is an optional closer for the reader (set when the reader was opened internally, e.g. from AddFS).
	// User-provided readers (from AddReader) do not set this field.
	closer io.Closer
	// reopen returns the same input read again from its first byte, in the
	// same state of compression as reader, with what to close when done. It is
	// nil for a reader a caller handed over, which can only be read once.
	reopen func() (io.Reader, func() error, error)
}

// ReaderOption configures one reader added with AddReader.
//
// It is the place per-source settings go. A reader has no path, so anything a
// file's name would have answered — which codec wraps it — has to be stated,
// and stating it here keeps AddReader's ordinary three-argument call unchanged.
type ReaderOption func(*readerInput)

// WithCompression declares the codec wrapping a reader passed to AddReader.
//
// Example:
//
//	gz, err := os.Open("users.csv.gz")
//	if err != nil {
//		return err
//	}
//	defer gz.Close()
//
//	builder.AddReader(gz, "users", filesql.FileTypeCSV, filesql.WithCompression(filesql.CompressionGZ))
func WithCompression(compression CompressionType) ReaderOption {
	return func(input *readerInput) {
		input.compression = compression
	}
}

// NewBuilder creates a new database builder.
//
// Start here when you need:
//   - Multiple data sources (files, streams, embedded FS)
//   - Auto-save functionality
//   - Custom chunk sizes for large files
//   - More control than the simple Open() function
//
// Example:
//
//	builder := filesql.NewBuilder().
//		AddPath("data.csv").
//		EnableAutoSave("./backup")
func NewBuilder() *DBBuilder {
	return &DBBuilder{
		paths:            make([]string, 0),
		filesystems:      make([]fs.FS, 0),
		readers:          make([]readerInput, 0),
		collectedPaths:   make([]string, 0),
		autoSaveConfig:   nil, // Default: no auto-save
		defaultChunkSize: defaultChunkSizeRows,
		logger:           newNopLogger(), // Default: no-op logger

		// Initialize internal processors
		validator:       newValidator(),
		fileProcessor:   newFileProcessor(),
		streamProcessor: newStreamProcessor(defaultChunkSizeRows),
	}
}

// changed records that the builder no longer matches the build it last ran,
// so the next one derives its paths and its filesystem readers again and puts
// what the caller has just said through the same checks as the rest. Every
// method that changes what the builder holds ends with it.
func (b *DBBuilder) changed() *DBBuilder {
	b.built = false
	return b
}

// AddPath adds a file or directory to load.
//
// Examples:
//   - Single file: AddPath("users.csv")
//   - Compressed: AddPath("data.tsv.gz")
//   - Directory: AddPath("/data/") // loads every file it holds this package reads
//
// A symbolic link found inside a directory is not loaded, so a directory
// brings in only the files it holds itself. A link passed to AddPath by name is
// followed, whether it names a file or a directory.
//
// Returns self for chaining.
func (b *DBBuilder) AddPath(path string) *DBBuilder {
	b.paths = append(b.paths, path)
	return b.changed()
}

// AddPaths adds multiple files or directories at once.
//
// Example:
//
//	builder.AddPaths("users.csv", "products.tsv", "/data/logs/")
//
// Returns self for chaining.
func (b *DBBuilder) AddPaths(paths ...string) *DBBuilder {
	b.paths = append(b.paths, paths...)
	return b.changed()
}

// AddReader adds data from an io.Reader (file, network stream, etc.).
//
// Parameters:
//   - reader: Any io.Reader (file, bytes.Buffer, http.Response.Body, etc.)
//   - tableName: Name for the SQL table (e.g., "users")
//   - fileType: Data format (FileTypeCSV, FileTypeTSV, FileTypeLTSV, etc.)
//   - opts: Per-source settings, such as WithCompression
//
// The reader's bytes are read as fileType directly. When they are wrapped in a
// codec, say so with WithCompression — a reader has no path to infer it from.
//
// Example:
//
//	resp, _ := http.Get("https://example.com/data.csv")
//	builder.AddReader(resp.Body, "remote_data", FileTypeCSV)
//
//	gz, _ := os.Open("users.csv.gz")
//	builder.AddReader(gz, "users", FileTypeCSV, WithCompression(CompressionGZ))
//
// Returns self for chaining.
func (b *DBBuilder) AddReader(reader io.Reader, tableName string, fileType FileType, opts ...ReaderOption) *DBBuilder {
	input := readerInput{
		reader:      reader,
		tableName:   tableName,
		fileType:    fileType,
		compression: CompressionNone,
	}
	for _, opt := range opts {
		opt(&input)
	}
	b.readers = append(b.readers, input)
	return b.changed()
}

// SetDefaultChunkSize sets chunk size (number of rows) for large file processing.
//
// Default: 1000 rows. Adjust based on available memory and processing needs.
// A size of zero or less is ignored and the current size is kept.
//
// Example:
//
//	builder.SetDefaultChunkSize(5000) // 5000 rows per chunk
//
// Returns self for chaining.
func (b *DBBuilder) SetDefaultChunkSize(size int) *DBBuilder {
	if size > 0 {
		b.defaultChunkSize = size
		// The processor is what reads in chunks, and it was built with the
		// default before this call. Leaving it to the validation would make the
		// option depend on the order it was set in, which no other option does.
		b.streamProcessor.setChunkSize(size)
	}
	return b.changed()
}

// WithMaxExpandedSize sets how far one input may grow past what its own bytes
// say before the load refuses it with ErrInputTooLarge. The default is 1 GiB.
//
// Two things make an input larger than it is, and the limit applies to each. A
// compressed source may decompress to at most this many bytes. And an XLSX row
// or LTSV record that names fewer cells than its table has columns has the rest
// filled in, and at most this many cells are filled in for one table, each
// counted as one byte. In a workbook the empty cells in front of the last one
// a row stores count as well, since a row that stores only its last cell has
// the ones before it filled in the same way. Neither costs the file anything.
// 65 KB of gzip can hold gigabytes, and 8 KB of workbook can ask for forty
// million cells.
//
// The limit covers the load. ExcelSheetsInFile and the read an in-place save
// does of the file it is about to replace decompress a workbook with no limit.
//
// Raise the limit to load an input that is larger than it for good reason, and
// pass math.MaxInt64 to load without one. A size of zero or less is ignored and
// the current limit is kept.
//
// Example:
//
//	builder.AddPath("events.csv.gz").WithMaxExpandedSize(8 << 30) // 8 GiB
//
// Returns self for chaining.
func (b *DBBuilder) WithMaxExpandedSize(bytes int64) *DBBuilder {
	if bytes > 0 {
		b.streamProcessor.maxExpanded = bytes
	}
	return b.changed()
}

// WithMalformedRowPolicy sets how a CSV/TSV record whose field count differs
// from the header is handled during import.
//
// The default is MalformedRowStop, which aborts the import with an error so a
// corrupt or misaligned file is not imported as partial or empty data. Use
// MalformedRowSkip to drop ragged rows and keep the well-formed ones, or
// MalformedRowFill to keep every short row by padding it with empty strings. A
// long row is refused whichever of the two is chosen, because truncating it
// would discard a cell the file holds without saying so.
//
// The policy reaches delimited text alone. A workbook's rows are checked by the
// XLSX reader itself, which refuses one wider than its header whatever this is
// set to; LTSV pads a missing label; and Parquet and JSON/JSONL carry no
// per-row field count to disagree about.
//
// Example:
//
//	builder.WithMalformedRowPolicy(filesql.MalformedRowSkip)
//
// Returns self for chaining.
func (b *DBBuilder) WithMalformedRowPolicy(policy MalformedRowPolicy) *DBBuilder {
	b.streamProcessor.malformedRowPolicy = policy
	return b.changed()
}

// WithExcelSheetPolicy decides which sheets of an Excel workbook this builder
// loads. It applies to every source: a path, a directory, an embedded
// filesystem, a reader, and a compressed workbook alike.
//
// The default is ExcelSheetPolicyAll, which loads every sheet whatever the
// workbook says about showing it. ExcelSheetPolicyVisibleOnly loads only the
// sheets the workbook shows, which is what a tool presenting a workbook to
// someone who did not build it usually wants: a hidden sheet holds the
// spreadsheet's own working-out, and turning that into a queryable table
// surprises the reader.
//
// Table names are worked out after the policy has run, so a hidden sheet that
// would sanitize to the same table as a visible one is not a collision when it
// is not loaded.
//
// Example:
//
//	builder.AddPath("book.xlsx").WithExcelSheetPolicy(filesql.ExcelSheetPolicyVisibleOnly)
//
// Returns self for chaining.
func (b *DBBuilder) WithExcelSheetPolicy(policy ExcelSheetPolicy) *DBBuilder {
	b.excelSheetPolicy = policy
	b.streamProcessor.excelSheetPolicy = policy
	return b.changed()
}

// WithLogger sets the logger this package reports its progress to: which files
// it collected, which table each one became, how many rows landed, and what
// failed. Nothing is logged by default.
//
// The logger is a *slog.Logger, so where the records go and which levels are
// kept are decided by the handler the caller builds, as they are everywhere
// else slog is used. A nil logger leaves the current one in place.
//
// Example:
//
//	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
//	builder.WithLogger(logger)
//
// Returns self for chaining.
func (b *DBBuilder) WithLogger(logger *slog.Logger) *DBBuilder {
	if logger != nil {
		b.logger = logger
	}
	return b.changed()
}

// AddFS adds files from an embedded filesystem (go:embed).
//
// Every file the filesystem holds in a format this package reads is found; the
// package documentation names them.
//
// Example:
//
//	//go:embed data/*.csv data/*.tsv
//	var dataFS embed.FS
//
//	builder.AddFS(dataFS)
//
// Returns self for chaining.
func (b *DBBuilder) AddFS(filesystem fs.FS) *DBBuilder {
	b.filesystems = append(b.filesystems, filesystem)
	return b.changed()
}

// EnableAutoSave automatically saves changes when the database is closed.
//
// Parameters:
//   - outputDir: Where to save files
//   - "" (empty): Overwrite original files
//   - "./backup": Save to backup directory
//
// Example:
//
//	builder.AddPath("data.csv").
//		EnableAutoSave("") // Auto-save to original file on db.Close()
//
// Only the empty string means the original files. A directory named with
// nothing but whitespace is refused with ErrEmptyPath when the builder opens,
// since it would be a directory of spaces in the working directory and this
// package refuses the same string as an input path.
//
// Overwrite mode writes each table back to the file it was loaded from, in that
// file's own format, compression and line terminator; options is ignored,
// because all of those are what the file already has. An output directory is an
// export instead, and writes what options says even when the directory named is
// the one a source was loaded from. Only those files are written: a table created
// during the session has no file to be written back to and is left unsaved, so
// pass an output directory when you want everything in the database on disk. A
// source this package reads but cannot write back, by its format (JSON, JSONL)
// or by its compression (bzip2), is refused when the builder opens rather than
// written as something else.
//
// A workbook is written onto the file it replaces: only the cells whose value
// changed are rewritten, so formulas, dates, styles and the sheets no table was
// loaded from stay as they were. Each table goes back to the sheet it was read
// from, under the name that sheet already had, and a table created during the
// session becomes a new sheet, unless its name is one a sheet already has that
// the sheet policy left out, which is refused rather than written over. A sheet
// the load read and no table remains for, which is what dropping or renaming a
// table leaves, refuses the save with ErrTableNotFound rather than keeping the
// rows it had beside the new sheet.
//
// A save of several sources produces all of them before it replaces any, so a
// save the writer refuses -- a tab in a TSV value, an LTSV table the session
// emptied -- leaves every source holding the rows it had rather than leaving the
// caller a directory holding two states of one session. What is left after that
// is the rename of each finished file over the source it replaces, which the
// operating system can still refuse: one refused after an earlier one has gone
// through leaves the sources before it replaced, and the error names the file it
// would not replace.
//
// The save runs once, when Close returns, so a database with auto-save is as
// safe to share across goroutines as one without it. A transaction still open
// at that point stops it: Close reports that the save was skipped rather than
// writing out rows the caller has neither committed nor rolled back.
//
// A path that is a symbolic link is followed: the file it names receives the
// rows and the link stays a link. A hard link is not, because a save is staged
// beside its destination and renamed over it, and a rename replaces the
// directory entry rather than the file: the path named receives the rows, and
// every other name for that file keeps the ones it had and becomes a file of
// its own.
//
// Returns self for chaining.
func (b *DBBuilder) EnableAutoSave(outputDir string, options ...DumpOptions) *DBBuilder {
	opts := NewDumpOptions()
	if len(options) > 0 {
		opts = options[0]
	}

	b.autoSaveConfig = &autoSaveConfig{
		enabled:   true,
		timing:    autoSaveOnClose, // Default to close-time saving
		outputDir: outputDir,
		options:   opts,
	}
	return b.changed()
}

// EnableAutoSaveOnCommit automatically saves changes after each transaction
// commit, and again when the database is closed.
//
// Use this for real-time persistence. Note: May impact performance.
//
// Example:
//
//	builder.AddPath("data.csv").
//		EnableAutoSaveOnCommit("./output") // Save after each commit
//
// Saving at close as well is what keeps a statement run outside a transaction
// from being lost: it is committed as soon as it runs, but no commit hook sees
// it. This timing therefore saves earlier and more often than EnableAutoSave,
// never less, and its save at close follows EnableAutoSave's rules.
//
// Returns self for chaining.
func (b *DBBuilder) EnableAutoSaveOnCommit(outputDir string, options ...DumpOptions) *DBBuilder {
	opts := NewDumpOptions()
	if len(options) > 0 {
		opts = options[0]
	}

	b.autoSaveConfig = &autoSaveConfig{
		enabled:   true,
		timing:    autoSaveOnCommit,
		outputDir: outputDir,
		options:   opts,
	}
	return b.changed()
}

// WithDialect sets the SQL dialect accepted by the database returned from Open
// and OpenReadOnly. Queries are translated from the given dialect to SQLite
// before execution; see the dialect package for the supported translations and
// their limitations.
//
// Loading data (CSV/TSV/Parquet/... ingestion) always uses SQLite internally
// regardless of this setting, so only the queries a caller runs are affected.
// The default is dialect.SQLite, which performs no translation.
//
// Constraints (enforced when the database is opened or loaded):
//   - The dialect must be one of the built-in dialects; see dialect.Dialects.
//   - A non-SQLite dialect cannot be combined with auto-save; the two connector
//     wrappers are not composed in this version.
//
// Example:
//
//	db, err := filesql.NewBuilder().
//		AddPath("users.csv").
//		WithDialect(dialect.PostgreSQL).
//		Open(ctx)
//	// ... db.Query("SELECT name::text FROM users WHERE name ILIKE 'a%'")
//
// Returns the builder for method chaining.
func (b *DBBuilder) WithDialect(d dialect.Dialect) *DBBuilder {
	b.sqlDialect = d
	return b.changed()
}

// refuseDialectForCallerDatabase refuses a load into a database this package
// did not open while a dialect that asks for translation is configured. SQLite,
// and the zero value that means it, ask for none and are let through.
//
// A dialect is a connector wrapping the database Open returns, so it cannot
// reach one the caller opened -- the same reason auto-save cannot, and auto-save
// has always been refused here by name. Accepting it and doing nothing left the
// caller's first dialect query answering SQLite's tokenizer error about a token
// they had not written, with no sentinel to match and no mention of the option
// that was dropped.
func (b *DBBuilder) refuseDialectForCallerDatabase(method string) error {
	if !b.usesDialectTranslation() {
		return nil
	}
	return fmt.Errorf("%w: WithDialect(%s) is not supported by %s; the dialect applies to the database Open and OpenReadOnly return, and the caller owns this one",
		ErrDatabaseOperation, b.sqlDialect, method)
}

// usesDialectTranslation reports whether a non-SQLite dialect is configured.
func (b *DBBuilder) usesDialectTranslation() bool {
	return b.sqlDialect != "" && b.sqlDialect != dialect.SQLite
}

// build validates all configured inputs and prepares the builder for opening a
// database. It performs the following operations:
//
// 1. Validates that at least one input source is configured
// 2. Checks existence and format of all file paths
// 3. Processes embedded filesystems by converting files to streaming readers
// 4. Validates that all files have supported extensions
//
// It runs once per builder: the second call returns immediately, because the
// third step adds to readers and repeating it would load every file of an
// added filesystem a second time. Nothing it derives reaches the builder until
// every check has passed, so a build that failed and is tried again -- after
// the caller created the file that was missing, say -- starts from the inputs
// the caller registered rather than from what the failed attempt left behind.
// The context is used for file operations and can be used for cancellation.
func (b *DBBuilder) build(ctx context.Context) error {
	if b.built {
		return nil
	}

	b.logger.Debug("starting build", "paths", len(b.paths), "filesystems", len(b.filesystems), "readers", len(b.readers))

	// Validate that we have at least one input
	if len(b.paths) == 0 && len(b.filesystems) == 0 && len(b.readers) == 0 {
		return fmt.Errorf("%w: at least one path must be provided", ErrNoFiles)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	// Use validator to validate auto-save config
	if err := b.validator.validateAutoSaveConfig(b.autoSaveConfig); err != nil {
		return err
	}

	// Validate the SQL dialect and its constraints.
	if err := b.validateDialect(); err != nil {
		return err
	}

	// Use file processor to collect paths
	collectedPaths, err := b.fileProcessor.collectFilesFromPaths(b.paths)
	if err != nil {
		return err
	}

	// Use file processor to handle filesystems
	fsReaders, err := b.fileProcessor.processFilesystemsToReaders(ctx, b.filesystems)
	if err != nil {
		return err
	}
	readers := make([]readerInput, 0, len(b.readers)+len(fsReaders))
	readers = append(readers, b.readers...)
	readers = append(readers, fsReaders...)

	// Use validator to validate reader inputs
	for _, readerInput := range readers {
		if err := b.validator.validateReader(readerInput.reader, readerInput.tableName, readerInput.fileType); err != nil {
			return err
		}
	}

	// Use validator to validate final state
	if err := b.validator.validateFinalState(collectedPaths, readers, b.paths); err != nil {
		return err
	}

	// Overwrite mode writes every source back to itself, and a source in a
	// format or a codec this package reads but does not write makes that save
	// fail. The file's name is the whole of the answer, so the caller hears it
	// here rather than from Close, after a session's work has been done.
	if b.autoSaveEnabled() && b.autoSaveConfig.outputDir == "" {
		// A database with no source that has a file has nothing to write back
		// to, and no path arrives later, so this is the last moment it can be
		// said.
		if len(collectedPaths) == 0 {
			return fmt.Errorf("%w: an in-place save writes each table back to the file it was loaded from,"+
				" and no source here has one; save to a directory instead", ErrNoFiles)
		}
		if err := checkOverwriteTargets(b.fileProcessor.deduplicateCompressedFiles(collectedPaths)); err != nil {
			return err
		}
	}

	// Pass logger to internal processors
	b.streamProcessor.setLogger(b.logger)
	b.fileProcessor.setLogger(b.logger)

	// Everything has passed, so what the build derived becomes the builder's.
	b.collectedPaths = collectedPaths
	b.derivedReaders = fsReaders
	b.built = true
	b.logger.Info("build completed", "collected_paths", len(b.collectedPaths), "readers", len(readers))
	return nil
}

// SkippedRows reports what WithMalformedRowPolicy(MalformedRowSkip) discarded
// during the most recent load, one entry per table that lost rows. A load that
// dropped nothing is not listed, so a non-empty result is always something
// worth telling a user about.
//
// Skipping is an instruction from the caller, but an instruction that reports
// nothing leaves one dropped row and most of the file dropped looking exactly
// alike — and a write-back afterwards makes either one permanent. The counts
// are what lets a caller say which of the two happened before that.
//
// A builder used again reports what that load dropped rather than the sum of
// every load it has run, so the counts stay counts of the file in front of the
// caller.
//
// It is valid after Open, LoadInto, or LoadIntoTx have run.
func (b *DBBuilder) SkippedRows() []SkippedRows {
	return b.streamProcessor.skippedRows()
}

// Open creates and returns a database connection using the configured inputs.
// It validates them first, so it can be called directly on the builder, and it
// creates an in-memory SQLite database and loads all configured files as tables
// using streaming.
//
// Table names are derived from file names without extensions:
// - "users.csv" becomes table "users"
// - "data.tsv.gz" becomes table "data"
// - "user-data.csv" becomes table "user_data" (hyphens become underscores)
// - "my file.csv" becomes table "my_file" (spaces become underscores)
//
// Special characters in file names are automatically sanitized for SQL safety.
//
// The returned database connection supports the full SQLite3 SQL syntax.
// Auto-save functionality is supported for both file paths and reader inputs.
// The caller is responsible for closing the connection when done.
//
// Returns a *sql.DB connection or an error if the database cannot be created.
func (b *DBBuilder) Open(ctx context.Context) (*sql.DB, error) {
	return b.open(ctx, false)
}

// open loads the configured inputs and returns the database handle the caller
// keeps. readOnly decides whether that handle's connections are opened with
// SQLite's query_only pragma; the loading itself always needs to write.
func (b *DBBuilder) open(ctx context.Context, readOnly bool) (*sql.DB, error) {
	b.logger.Debug("opening database")

	if err := b.build(ctx); err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Use file processor to deduplicate compressed files
	b.collectedPaths = b.fileProcessor.deduplicateCompressedFiles(b.collectedPaths)

	b.logger.Debug("creating in-memory database")
	db, err := b.createInMemoryDatabase()
	if err != nil {
		b.logger.Error("failed to create database", "error", err)
		return nil, err
	}

	// Use stream processor for all streaming operations (now includes XLSX support)
	if err := b.loadIntoExecutor(ctx, db); err != nil {
		b.logger.Error("failed to load the configured sources", "error", err)
		_ = db.Close() // Ignore close error during error handling
		return nil, err
	}

	if err := b.validateDatabaseConnection(ctx, db); err != nil {
		_ = db.Close() // Ignore close error during error handling
		return nil, err
	}

	db, err = b.setupAutoSaveIfNeeded(ctx, db, readOnly)
	if err != nil {
		return nil, err
	}

	db, err = b.setupDialectIfNeeded(ctx, db, readOnly)
	if err != nil {
		return nil, err
	}

	db, err = b.setupReadOnlyIfNeeded(ctx, db, readOnly)
	if err != nil {
		return nil, err
	}

	b.logger.Info("database opened successfully")
	return db, nil
}

// validateDialect checks the configured SQL dialect and rejects unsupported
// combinations. It is a no-op for the default (SQLite) dialect.
func (b *DBBuilder) validateDialect() error {
	if !b.usesDialectTranslation() {
		return nil
	}
	// The dialect must be translatable, which a probe translation is what
	// establishes: Translate of a trivial query surfaces
	// dialect.ErrUnknownDialect for an unrecognized dialect.
	if _, err := dialect.Translate(b.sqlDialect, "SELECT 1"); err != nil {
		if errors.Is(err, dialect.ErrUnknownDialect) {
			return fmt.Errorf("%w: unknown SQL dialect %q", ErrDatabaseOperation, b.sqlDialect)
		}
		return fmt.Errorf("%w: dialect %q is not usable: %w", ErrDatabaseOperation, b.sqlDialect, err)
	}
	if b.autoSaveConfig != nil && b.autoSaveConfig.enabled {
		return fmt.Errorf("%w: WithDialect(%s) cannot be combined with auto-save", ErrDatabaseOperation, b.sqlDialect)
	}
	return nil
}

// OpenReadOnly is Open for a caller who means only to read. The database it
// returns is an ordinary *sql.DB, and every connection it opens carries SQLite's
// query_only pragma, so a statement that would change the database fails in the
// engine rather than being turned away by this package.
//
// That makes the refusal complete in a way inspecting the SQL could not be: a
// write reached through Query rather than Exec, through a prepared statement, or
// inside a transaction is refused the same way, and the error is the driver's --
// SQLite's "attempt to write a readonly database" -- rather than a sentinel of
// filesql's own. A caller can still lift the restriction on a connection by
// running "PRAGMA query_only = 0"; the pragma guards against writing by
// accident, not against a caller who sets out to write.
//
// It composes with the rest of the builder. With WithDialect the returned
// database still translates queries; with EnableAutoSave a close still writes
// the tables back out, which for a read-only handle means writing out what was
// loaded. The caller closes the returned database as they would any other.
//
// Example:
//
//	db, err := filesql.NewBuilder().AddPath("payment.ach").OpenReadOnly(ctx)
//	if err != nil {
//		return err
//	}
//	defer db.Close()
//
//	// Reads work.
//	rows, err := db.QueryContext(ctx, "SELECT * FROM payment_entries")
//
//	// Writes are refused by SQLite.
//	_, err = db.ExecContext(ctx, "DELETE FROM payment_entries")
func (b *DBBuilder) OpenReadOnly(ctx context.Context) (*sql.DB, error) {
	return b.open(ctx, true)
}

// LoadInto loads the builder's configured inputs into an existing database
// instead of creating a new in-memory one as Open does. Use it to combine
// file-derived tables with a caller-managed database, such as a long-lived
// session or a database that already holds other tables, without copying the
// data through a second database.
//
// Semantics:
//   - A table whose name matches a loaded file or sheet is replaced (dropped and
//     recreated), so reloading a file is idempotent and same-named inputs are
//     last-wins. Other tables in db are left untouched.
//   - The caller keeps ownership of db. LoadInto never closes it, even on error.
//   - Each input is loaded atomically: a file that fails partway leaves the
//     database as it was, including the table it was replacing. Inputs are not
//     atomic with respect to each other, so when the third of three files fails
//     the first two are loaded. Use LoadIntoTx when the whole set has to land or
//     none of it.
//   - For an in-memory database, pin the pool to one connection
//     (db.SetMaxOpenConns(1)). SQLite ":memory:" is private per connection, so a
//     multi-connection pool would not share the loaded tables.
//   - Several goroutines may load into one database. A load that meets another
//     load's lock waits for it -- five seconds of waiting, half a minute in
//     all -- and then returns the error the database gave. A reader is the
//     exception: it cannot be read a second time, so only the step before the
//     reading is tried again.
//
// Auto-save is not supported because the caller owns the database lifecycle;
// configuring it returns an error. WithDialect is refused for the same reason
// when it asks for a translation -- the dialect is a connector wrapping the
// database Open returns, so it cannot reach one the caller opened. SQLite asks
// for no translation and is accepted.
//
// Example:
//
//	db, _ := sql.Open("sqlite", ":memory:")
//	db.SetMaxOpenConns(1)
//	if err := filesql.NewBuilder().AddPath("users.csv").LoadInto(ctx, db); err != nil {
//		return err
//	}
//	// db now has a "users" table alongside any tables it already had.
func (b *DBBuilder) LoadInto(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return fmt.Errorf("%w: target database is nil", ErrDatabaseOperation)
	}
	if b.autoSaveConfig != nil && b.autoSaveConfig.enabled {
		return fmt.Errorf("%w: auto-save is not supported by LoadInto; the caller owns the database lifecycle", ErrDatabaseOperation)
	}
	if err := b.refuseDialectForCallerDatabase("LoadInto"); err != nil {
		return err
	}

	if err := b.build(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	b.collectedPaths = b.fileProcessor.deduplicateCompressedFiles(b.collectedPaths)

	// Replace same-named tables so loading into an existing database is last-wins
	// rather than erroring on or appending to a pre-existing table. Reset
	// afterward so reusing the builder (e.g. a later Open) is not affected.
	b.streamProcessor.replaceExisting = true
	defer func() { b.streamProcessor.replaceExisting = false }()

	return b.loadIntoExecutor(ctx, db)
}

// LoadIntoTx loads the builder's inputs into an existing transaction. No
// transaction is started or committed by this method; the caller owns the
// transaction and decides whether all changes are committed or rolled back.
// This is intended for callers that need several files, including table
// replacement and empty-table creation, to be one atomic operation.
// Write-back metadata for ACH and Fedwire files is written inside tx, so a
// rollback discards it along with the tables it describes.
//
// Each input loads under a savepoint, so an input that fails partway is rolled
// back to where it began: the table it was replacing stands as it was, and
// nothing of the failed input remains. Begin tx with a context of its own to
// keep it usable after such a failure, since canceling the context it was begun
// with ends the whole transaction.
//
// Auto-save is refused, as it is by LoadInto, and so is a WithDialect that asks
// for a translation: both apply to the database Open returns, and the caller
// owns this one. SQLite asks for none and is accepted.
func (b *DBBuilder) LoadIntoTx(ctx context.Context, tx *sql.Tx) error {
	if tx == nil {
		return fmt.Errorf("%w: target transaction is nil", ErrDatabaseOperation)
	}
	if b.autoSaveConfig != nil && b.autoSaveConfig.enabled {
		return fmt.Errorf("%w: auto-save is not supported by LoadIntoTx", ErrDatabaseOperation)
	}
	if err := b.refuseDialectForCallerDatabase("LoadIntoTx"); err != nil {
		return err
	}
	if err := b.build(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.collectedPaths = b.fileProcessor.deduplicateCompressedFiles(b.collectedPaths)
	b.streamProcessor.replaceExisting = true
	defer func() { b.streamProcessor.replaceExisting = false }()
	return b.loadIntoExecutor(ctx, tx)
}

// loadIntoExecutor reads every configured source into db. It is the one place
// a load begins, which is what lets the record of the rows a load skipped
// describe that load rather than every load the builder has ever run.
func (b *DBBuilder) loadIntoExecutor(ctx context.Context, db dbtx) error {
	b.streamProcessor.forgetSkippedRows()

	if err := b.streamProcessor.streamAllFilesToDatabase(ctx, db, b.collectedPaths); err != nil {
		return err
	}
	readers := make([]readerInput, 0, len(b.readers)+len(b.derivedReaders))
	readers = append(readers, b.readers...)
	readers = append(readers, b.derivedReaders...)
	return b.streamProcessor.streamAllReadersToDatabase(ctx, db, readers)
}

// deduplicateCompressedFiles removes compressed duplicates when uncompressed versions exist.
// DEPRECATED: This method has been moved to fileProcessor.deduplicateCompressedFiles()
// createInMemoryDatabase creates a new in-memory SQLite database connection.
func (b *DBBuilder) createInMemoryDatabase() (*sql.DB, error) {
	// Use a uniquely-named shared-cache in-memory database rather than a bare
	// ":memory:" connection. A bare ":memory:" database is private to a single
	// connection, which forced earlier versions to reuse one connection for the
	// whole pool and made the returned *sql.DB unsafe to use from multiple
	// goroutines. With "mode=memory&cache=shared&_dqs=false" every pooled connection opens
	// its own real connection to the same in-memory database, so database/sql
	// can serialize access per connection: the result is safe to share across
	// goroutines and still supports queries issued while iterating rows.
	name, err := randomMemoryDBName()
	if err != nil {
		return nil, fmt.Errorf("%w: failed to name in-memory database: %w", ErrDatabaseOperation, err)
	}
	// _dqs=false turns off SQLite's double-quoted string literal quirk, under
	// which a double-quoted name that matches no column is read as a string
	// rather than refused: a mistyped column name answered its own spelling
	// for every row, and one written in a WHERE compared that spelling and
	// quietly matched nothing. Names are quoted throughout this package and by
	// the dialect translation, so the quirk was reachable from every query.
	dsn := fmt.Sprintf("file:%s?mode=memory&cache=shared&_dqs=false", name)
	drv, err := sqliteDriver()
	if err != nil {
		return nil, err
	}
	b.gate = newTxGate()
	db := sql.OpenDB(&guardedConnector{drv: drv, dsn: dsn, gate: b.gate})
	// Remember the DSN so a dialect-translating connector can open its own
	// connections to the same shared-cache in-memory database (see
	// setupDialectIfNeeded).
	b.memDSN = dsn
	// A shared-cache in-memory database is discarded once its last connection
	// closes. Disable idle timeouts so the pool keeps at least one connection
	// (and therefore the data) alive until the caller closes the *sql.DB.
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)
	return db, nil
}

// randomMemoryDBName returns a process-unique name for a shared-cache in-memory
// SQLite database. A random name keeps separate filesql databases from sharing
// the same in-memory cache within a process.
func randomMemoryDBName() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return "filesql_mem_" + hex.EncodeToString(buf[:]), nil
}

// validateDatabaseConnection validates the database connection is working.
func (b *DBBuilder) validateDatabaseConnection(ctx context.Context, db *sql.DB) error {
	if err := db.PingContext(ctx); err != nil {
		closeErr := db.Close()

		var allErrors []error
		allErrors = append(allErrors, err)
		if closeErr != nil {
			allErrors = append(allErrors, fmt.Errorf("failed to close database: %w", closeErr))
		}

		return errors.Join(allErrors...)
	}
	return nil
}

// setupAutoSaveIfNeeded swaps the plain loader database for one whose
// connections run the save when the caller closes it. It is a no-op when
// auto-save is off.
//
// The loaded data lives in a shared-cache in-memory database, so the auto-save
// database opens its own connections to the same DSN rather than loading the
// files a second time. A live connection is established before the loader
// database is closed, so the shared cache—and the data—survives the swap.
func (b *DBBuilder) setupAutoSaveIfNeeded(ctx context.Context, db *sql.DB, readOnly bool) (*sql.DB, error) {
	if !b.autoSaveEnabled() {
		return db, nil
	}
	if b.memDSN == "" {
		_ = db.Close()
		return nil, fmt.Errorf("%w: auto-save requires the in-memory database DSN", ErrDatabaseOperation)
	}

	connector := &autoSaveConnector{
		drv:              db.Driver(),
		dsn:              b.handleDSN(readOnly),
		autoSaveConfig:   b.autoSaveConfig,
		originalPaths:    b.collectOriginalPaths(),
		readOnly:         readOnly,
		gate:             b.gate,
		excelSheetPolicy: b.excelSheetPolicy,
	}
	// The connector's own connection is what keeps the shared-cache database
	// alive between pooled connections, so it has to exist before the loader
	// database closes.
	if err := connector.open(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: failed to open auto-save database: %w", ErrDatabaseOperation, err)
	}

	adb := sql.OpenDB(connector)
	if err := adb.PingContext(ctx); err != nil {
		_ = adb.Close()
		_ = db.Close()
		return nil, fmt.Errorf("%w: failed to open auto-save database: %w", ErrDatabaseOperation, err)
	}
	if err := db.Close(); err != nil {
		_ = adb.Close()
		return nil, fmt.Errorf("%w: failed to close intermediate database: %w", ErrDatabaseOperation, err)
	}

	// Everything that could still discard the data is behind us, so a close from
	// here on is the caller's and has to save.
	connector.arm()
	return adb, nil
}

// setupDialectIfNeeded swaps the plain loader database for one whose queries are
// translated from the configured dialect to SQLite. It is a no-op for the
// default (SQLite) dialect.
//
// The loaded data lives in a shared-cache in-memory database, so the translating
// database can open its own connection to the same DSN. A live connection is
// established (via Ping) before the loader database is closed, so the shared
// cache—and the data—survives the swap.
func (b *DBBuilder) setupDialectIfNeeded(ctx context.Context, db *sql.DB, readOnly bool) (*sql.DB, error) {
	if !b.usesDialectTranslation() {
		return db, nil
	}
	if b.memDSN == "" {
		_ = db.Close()
		return nil, fmt.Errorf("%w: dialect translation requires the in-memory database DSN", ErrDatabaseOperation)
	}

	// Register the dialect helper UDFs before opening the connection that runs
	// translated queries; modernc exposes functions only to connections opened
	// afterward.
	if err := dialect.RegisterFunctions(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: failed to register dialect functions: %w", ErrDatabaseOperation, err)
	}

	// Open translated connections through the same driver instance the loader
	// used, so the dialect helper functions registered above are visible.
	tdb := sql.OpenDB(&dialectConnector{drv: db.Driver(), dsn: b.handleDSN(readOnly), sqlDialect: b.sqlDialect, readOnly: readOnly, gate: b.gate})
	tdb.SetConnMaxIdleTime(0)
	tdb.SetConnMaxLifetime(0)

	if err := tdb.PingContext(ctx); err != nil {
		_ = tdb.Close()
		_ = db.Close()
		return nil, fmt.Errorf("%w: failed to open dialect database: %w", ErrDatabaseOperation, err)
	}

	if err := db.Close(); err != nil {
		_ = tdb.Close()
		return nil, fmt.Errorf("%w: failed to close loader database: %w", ErrDatabaseOperation, err)
	}
	return tdb, nil
}

// setupReadOnlyIfNeeded swaps the loader database for one whose connections
// refuse to write. It is a no-op for a writable open, and for a read-only open
// whose handle was already built by one of the swaps above: those open their
// connections through handleDSN, so they carry the pragma already.
func (b *DBBuilder) setupReadOnlyIfNeeded(ctx context.Context, db *sql.DB, readOnly bool) (*sql.DB, error) {
	if !readOnly || b.autoSaveEnabled() || b.usesDialectTranslation() {
		return db, nil
	}
	if b.memDSN == "" {
		_ = db.Close()
		return nil, fmt.Errorf("%w: read-only mode requires the in-memory database DSN", ErrDatabaseOperation)
	}

	rodb := sql.OpenDB(&guardedConnector{drv: db.Driver(), dsn: b.handleDSN(true), readOnly: true, gate: b.gate})
	rodb.SetConnMaxIdleTime(0)
	rodb.SetConnMaxLifetime(0)

	// A live connection has to exist before the loader database closes, or the
	// shared cache -- and the loaded data with it -- is discarded.
	if err := rodb.PingContext(ctx); err != nil {
		_ = rodb.Close()
		_ = db.Close()
		return nil, fmt.Errorf("%w: failed to open read-only database: %w", ErrDatabaseOperation, err)
	}

	if err := db.Close(); err != nil {
		_ = rodb.Close()
		return nil, fmt.Errorf("%w: failed to close loader database: %w", ErrDatabaseOperation, err)
	}
	return rodb, nil
}

// autoSaveEnabled reports whether a close of the returned database has to write
// the tables back out.
func (b *DBBuilder) autoSaveEnabled() bool {
	return b.autoSaveConfig != nil && b.autoSaveConfig.enabled
}

// handleDSN is the DSN the database handed to the caller opens its connections
// with. It is the loader's DSN, plus SQLite's query_only pragma when the caller
// asked for a read-only database: the pragma is per-connection, so it has to be
// part of the DSN every one of that handle's connections is opened from rather
// than a statement run once on whichever connection happened to be first.
func (b *DBBuilder) handleDSN(readOnly bool) string {
	if !readOnly {
		return b.memDSN
	}
	// memDSN always carries a query string, so the pragma is appended with "&".
	return b.memDSN + "&_pragma=query_only(1)"
}

// collectOriginalPaths collects original file paths for overwrite mode
func (b *DBBuilder) collectOriginalPaths() []string {
	paths := make([]string, 0, len(b.collectedPaths))
	paths = append(paths, b.collectedPaths...)
	return paths
}

using Shared.Processor.Models;

namespace Processor.CompressedFileWriter.Models;

/// <summary>
/// Configuration extracted from AddressEntity for compressed file writing operations
/// </summary>
public class CompressedFileWriterConfiguration
{
    // ========================================
    // 1. OUTPUT CONFIGURATION
    // ========================================
    public string OutputFolderPath { get; set; } = string.Empty;

    // ========================================
    // 2. FILE CREATION CONFIGURATION
    // ========================================
    public long MinContentSize { get; set; } = 0;
    public long MaxContentSize { get; set; } = long.MaxValue;
    public bool OverwriteExistingFiles { get; set; } = false;
    public bool CreateDirectoryStructure { get; set; } = true;
    public bool PreserveArchiveStructure { get; set; } = true;

    // ========================================
    // 3. CONTENT PROCESSING CONFIGURATION (same as FileWriterProcessor)
    // ========================================
    public bool DecodeContentFromBase64 { get; set; } = true; // Always decode from CompressedFileReaderProcessor

    // ========================================
    // 5. FILE PROCESSING CONFIGURATION (same as FileWriterProcessor)
    // ========================================
    public FileProcessingMode ProcessingMode { get; set; } = FileProcessingMode.LeaveUnchanged;
    public string ProcessedExtension { get; set; } = ".written";
    public string BackupFolder { get; set; } = string.Empty;

    // ========================================
    // 6. PERFORMANCE CONFIGURATION (simplified)
    // ========================================
    public int ProcessingTimeoutMs { get; set; } = 300000; // 5 minutes (same as FileWriterProcessor)
    public int FileWriteTimeoutMs { get; set; } = 60000; // 1 minute (same as FileWriterProcessor)

    // ========================================
    // 7. NAMING CONFIGURATION (simplified)
    // ========================================
    public string TimestampFormat { get; set; } = "yyyyMMdd_HHmmss";
    public bool IncludeTimestampInFileName { get; set; } = false;
}

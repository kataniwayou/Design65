using Shared.Processor.Models;

namespace Processor.FileWriter.Models;

/// <summary>
/// Configuration extracted from AddressEntity for file writing operations
/// </summary>
public class FileWriterConfiguration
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

    // ========================================
    // 3. PROCESSING CONFIGURATION
    // ========================================
    public FileProcessingMode ProcessingMode { get; set; } = FileProcessingMode.LeaveUnchanged;
    public string ProcessedExtension { get; set; } = ".written";
    public string BackupFolder { get; set; } = string.Empty;
    public bool DecodeContentFromBase64 { get; set; } = false;

    // ========================================
    // 4. PERFORMANCE CONFIGURATION
    // ========================================
    public int MaxFilesToProcess { get; set; } = 100;
    public int ProcessingTimeoutMs { get; set; } = 300000; // 5 minutes in milliseconds
    public int FileWriteTimeoutMs { get; set; } = 60000; // 1 minute in milliseconds

    // ========================================
    // 5. ADVANCED PROCESSING CONFIGURATION
    // ========================================
    public long MaxFileSize { get; set; } = 100 * 1024 * 1024; // 100MB max file size for writing

    // ========================================
    // 6. FILE WRITING SPECIFIC CONFIGURATION
    // ========================================
    public bool OverwriteExistingFiles { get; set; } = false;
    public string TimestampFormat { get; set; } = "yyyyMMdd_HHmmss";
}

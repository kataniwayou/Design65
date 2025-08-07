using Shared.Processor.Models;

namespace Processor.FileReader.Models;

/// <summary>
/// Configuration extracted from AddressEntity for file reading operations
/// </summary>
public class FileReaderConfiguration
{
    // ========================================
    // 1. DISCOVERY CONFIGURATION
    // ========================================
    public string FolderPath { get; set; } = string.Empty;
    public string SearchPattern { get; set; } = "*.*";
    public int MaxFilesToRead { get; set; } = 100;

    // ========================================
    // 2. FILTERING CONFIGURATION
    // ========================================
    public long MinFileSize { get; set; } = 0;
    public long MaxFileSize { get; set; } = long.MaxValue;

    // ========================================
    // 3. PROCESSING CONFIGURATION
    // ========================================
    public FileProcessingMode ProcessingMode { get; set; } = FileProcessingMode.LeaveUnchanged;
    public string ProcessedExtension { get; set; } = ".processed";
    public string BackupFolder { get; set; } = string.Empty;
    public bool EncodeContentToBase64 { get; set; } = false;

    // ========================================
    // 4. PERFORMANCE CONFIGURATION
    // ========================================
    public int MaxFilesToProcess { get; set; } = 100;
    public int ProcessingTimeoutMs { get; set; } = 300000; // 5 minutes in milliseconds
    public int FileReadTimeoutMs { get; set; } = 60000; // 1 minute in milliseconds

    // ========================================
    // 5. BACKUP CONFIGURATION
    // ========================================
    public string TimestampFormat { get; set; } = "yyyyMMdd_HHmmss";
}

using System.Collections.Concurrent;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Shared.Correlation;
using Shared.Extensions;
using Shared.Processor.Interfaces;
using Shared.Processor.Models;
using Shared.Processor.Utilities;
using Shared.Services;

namespace Shared.Processor.Services;

/// <summary>
/// Coordination strategy for file-preserving processing modes
/// Uses file renaming with pod extensions for coordination
/// Suitable for: LeaveUnchanged, MarkAsProcessed, CopyToBackup, BackupAndMarkProcessed
/// </summary>
public class FileRenameCoordination : IProcessingModeCoordination
{
    private readonly ICacheService _cacheService;
    private readonly string _podId;
    private readonly ILogger<FileRenameCoordination> _logger;
    
    private const string FILE_CLAIMS_MAP = "file-processing-claims";
    private const int DEFAULT_CLAIM_TIMEOUT_MINUTES = 10;
    private const int DEFAULT_MAX_CONCURRENT_FILES = 10;

    public FileProcessingMode ProcessingMode { get; }

    public FileRenameCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        ILogger<FileRenameCoordination> logger,
        FileProcessingMode processingMode)
    {
        _cacheService = cacheService;
        _podId = Environment.MachineName + "-" + Environment.ProcessId;
        _logger = logger;
        ProcessingMode = processingMode;
    }

    public async Task<List<string>> ProcessFilesAsync(
        string directoryPath,
        string searchPattern,
        Func<string, Task> fileProcessor,
        CancellationToken cancellationToken = default)
    {
        var processedFiles = new ConcurrentBag<string>();
        
        _logger.LogInformationWithCorrelation(
            "Starting file-rename coordination for directory: {DirectoryPath}, Pattern: {SearchPattern}, Mode: {ProcessingMode}",
            directoryPath, searchPattern, ProcessingMode);

        try
        {
            // Discover files using pattern expander
            var allFiles = FilePatternExpander.EnumerateFiles(directoryPath, searchPattern).ToList();
            
            if (allFiles.Count == 0)
            {
                _logger.LogInformationWithCorrelation(
                    "No files found matching pattern: {SearchPattern} in directory: {DirectoryPath}",
                    searchPattern, directoryPath);
                return new List<string>();
            }

            _logger.LogInformationWithCorrelation(
                "Found {FileCount} files to process in directory: {DirectoryPath}",
                allFiles.Count, directoryPath);

            // Process files with concurrency control
            using var semaphore = new SemaphoreSlim(DEFAULT_MAX_CONCURRENT_FILES, DEFAULT_MAX_CONCURRENT_FILES);
            
            var tasks = allFiles.Select(async filePath =>
            {
                await semaphore.WaitAsync(cancellationToken);
                try
                {
                    var success = await TryClaimAndProcessFileAsync(filePath, fileProcessor, cancellationToken);
                    if (success)
                    {
                        processedFiles.Add(filePath);
                    }
                }
                finally
                {
                    semaphore.Release();
                }
            });

            await Task.WhenAll(tasks);

            var processedList = processedFiles.ToList();
            _logger.LogInformationWithCorrelation(
                "File-rename coordination completed. Processed: {ProcessedCount}/{TotalCount} files",
                processedList.Count, allFiles.Count);

            return processedList;
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Error during file-rename coordination in directory: {DirectoryPath}",
                directoryPath);
            throw;
        }
    }

    private async Task<bool> TryClaimAndProcessFileAsync(
        string filePath,
        Func<string, Task> fileProcessor,
        CancellationToken cancellationToken)
    {
        var fileName = Path.GetFileName(filePath);
        var claimKey = $"file-claim:{fileName}";
        var claimValue = CreateClaimValue(_podId, DateTime.UtcNow);
        var claimTimeout = TimeSpan.FromMinutes(DEFAULT_CLAIM_TIMEOUT_MINUTES);

        try
        {
            // Try to claim the file atomically
            var previousClaim = await _cacheService.PutIfAbsentAsync(FILE_CLAIMS_MAP, claimKey, claimValue, claimTimeout);
            
            if (previousClaim != null)
            {
                // File already claimed by another pod
                _logger.LogDebugWithCorrelation(
                    "File already claimed by another pod: {FileName}. Pod: {PodId}", fileName, _podId);
                return false;
            }

            _logger.LogDebugWithCorrelation(
                "Successfully claimed file: {FileName}. Pod: {PodId}", fileName, _podId);

            try
            {
                // Process the file using the provided processor function
                await fileProcessor(filePath);

                // Apply mode-aware post-processing coordination
                ApplyModeAwareCoordination(filePath);

                return true;
            }
            finally
            {
                // Always release the claim
                try
                {
                    await _cacheService.RemoveAsync(FILE_CLAIMS_MAP, claimKey);
                    _logger.LogDebugWithCorrelation(
                        "Released claim for file: {FileName}. Pod: {PodId}", fileName, _podId);
                }
                catch (Exception releaseEx)
                {
                    _logger.LogWarningWithCorrelation(releaseEx,
                        "Failed to release claim for file: {FileName}. Pod: {PodId}", fileName, _podId);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Error processing file: {FileName}. Pod: {PodId}", fileName, _podId);
            return false;
        }
    }

    private static string CreateClaimValue(string podId, DateTime timestamp)
    {
        return $"{podId}:{timestamp:yyyy-MM-ddTHH:mm:ss.fffZ}";
    }

    /// <summary>
    /// Applies mode-aware coordination logic after file processing
    /// Only renames files when appropriate for the specific processing mode
    /// </summary>
    private void ApplyModeAwareCoordination(string filePath)
    {
        if (!File.Exists(filePath))
        {
            _logger.LogInformationWithCorrelation(
                "File already moved/deleted by processor: {FilePath}. Pod: {PodId}",
                filePath, _podId);
            return;
        }

        switch (ProcessingMode)
        {
            case FileProcessingMode.LeaveUnchanged:
                // File should remain completely unchanged - no coordination renaming needed
                _logger.LogInformationWithCorrelation(
                    "File left unchanged as intended (LeaveUnchanged mode): {FilePath}. Pod: {PodId}",
                    filePath, _podId);
                break;

            case FileProcessingMode.CopyToBackup:
                // Original file should remain unchanged - no coordination renaming needed
                _logger.LogInformationWithCorrelation(
                    "Original file preserved as intended (CopyToBackup mode): {FilePath}. Pod: {PodId}",
                    filePath, _podId);
                break;

            case FileProcessingMode.MarkAsProcessed:
            case FileProcessingMode.BackupAndMarkProcessed:
                // These modes should have renamed the file already
                // If file still exists with original name, the processor didn't rename it as expected
                // Apply pod extension for coordination tracking
                ApplyCoordinationRename(filePath,
                    "File not renamed by processor as expected - applying coordination rename");
                break;

            default:
                // For any other modes, apply coordination rename as fallback
                ApplyCoordinationRename(filePath,
                    "Applying coordination rename for mode");
                break;
        }
    }

    /// <summary>
    /// Applies coordination-based renaming with pod extension
    /// </summary>
    private void ApplyCoordinationRename(string filePath, string reason)
    {
        try
        {
            var newPath = GenerateProcessedFileName(filePath, _podId);
            File.Move(filePath, newPath);

            _logger.LogInformationWithCorrelation(
                "{Reason}: {OriginalPath} -> {NewPath}. Pod: {PodId}",
                reason, filePath, newPath, _podId);
        }
        catch (Exception ex)
        {
            _logger.LogWarningWithCorrelation(ex,
                "Failed to apply coordination rename for file: {FilePath}. Pod: {PodId}",
                filePath, _podId);
            throw;
        }
    }

    private static string GenerateProcessedFileName(string originalPath, string podId)
    {
        return $"{originalPath}.processed-{podId}";
    }

    public string GetStrategyDescription()
    {
        return $"Mode-aware file coordination for {ProcessingMode} mode - respects processing mode behavior";
    }
}

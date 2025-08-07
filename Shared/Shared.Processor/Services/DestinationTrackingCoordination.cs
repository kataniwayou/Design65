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
/// Coordination strategy for file-relocating processing modes
/// Uses destination tracking without source file operations
/// Suitable for: MoveToBackup
/// </summary>
public class DestinationTrackingCoordination : IProcessingModeCoordination
{
    private readonly ICacheService _cacheService;
    private readonly string _podId;
    private readonly ILogger<DestinationTrackingCoordination> _logger;
    
    private const string FILE_CLAIMS_MAP = "file-processing-claims";
    private const string MOVED_FILES_MAP = "moved-files-tracking";
    private const int DEFAULT_CLAIM_TIMEOUT_MINUTES = 10;
    private const int DEFAULT_TRACKING_HOURS = 24;
    private const int DEFAULT_MAX_CONCURRENT_FILES = 15; // Medium concurrency

    public FileProcessingMode ProcessingMode { get; }

    public DestinationTrackingCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        ILogger<DestinationTrackingCoordination> logger,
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
            "Starting destination-tracking coordination for directory: {DirectoryPath}, Pattern: {SearchPattern}, Mode: {ProcessingMode}",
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

            // Process files with medium concurrency (file moves can be I/O intensive)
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
                "Destination-tracking coordination completed. Processed: {ProcessedCount}/{TotalCount} files",
                processedList.Count, allFiles.Count);

            return processedList;
        }
        catch (Exception ex)
        {
            _logger.LogErrorWithCorrelation(ex,
                "Error during destination-tracking coordination in directory: {DirectoryPath}",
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
                
                // For file-relocating modes, track the move operation in cache
                await TrackMovedFileInCacheAsync(filePath);
                
                _logger.LogInformationWithCorrelation(
                    "Successfully processed file (destination tracking): {FilePath}. Pod: {PodId}",
                    filePath, _podId);
                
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

    private async Task TrackMovedFileInCacheAsync(string originalFilePath)
    {
        try
        {
            var fileName = Path.GetFileName(originalFilePath);
            var trackingKey = $"moved:{fileName}";
            var trackingValue = CreateMoveTrackingValue(_podId, DateTime.UtcNow, originalFilePath);
            var trackingTimeout = TimeSpan.FromHours(DEFAULT_TRACKING_HOURS);

            await _cacheService.SetAsync(MOVED_FILES_MAP, trackingKey, trackingValue, trackingTimeout);
            
            _logger.LogDebugWithCorrelation(
                "Tracked moved file in cache: {FileName}. Pod: {PodId}", fileName, _podId);
        }
        catch (Exception ex)
        {
            _logger.LogWarningWithCorrelation(ex,
                "Failed to track moved file in cache: {FilePath}. Pod: {PodId}", originalFilePath, _podId);
            // Don't throw - this is just tracking, not critical for processing
        }
    }

    private static string CreateClaimValue(string podId, DateTime timestamp)
    {
        return $"{podId}:{timestamp:yyyy-MM-ddTHH:mm:ss.fffZ}";
    }

    private static string CreateMoveTrackingValue(string podId, DateTime timestamp, string originalPath)
    {
        return $"{podId}:{timestamp:yyyy-MM-ddTHH:mm:ss.fffZ}:moved:{originalPath}";
    }

    public string GetStrategyDescription()
    {
        return $"Destination-tracking coordination for {ProcessingMode} mode - tracks file moves without source operations";
    }
}

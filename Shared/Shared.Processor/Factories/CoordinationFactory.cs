using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Shared.Processor.Interfaces;
using Shared.Processor.Models;
using Shared.Processor.Services;
using Shared.Services;

namespace Shared.Processor.Factories;

/// <summary>
/// Factory for creating processing mode-specific coordination strategies
/// Automatically selects the appropriate coordination approach based on processing mode
/// Zero configuration required - everything is automatic
/// </summary>
public static class CoordinationFactory
{
    /// <summary>
    /// Creates the appropriate coordination strategy for the given processing mode
    /// </summary>
    /// <param name="processingMode">The file processing mode</param>
    /// <param name="serviceProvider">Service provider for dependency injection</param>
    /// <returns>Coordination strategy optimized for the processing mode</returns>
    public static IProcessingModeCoordination CreateForMode(
        FileProcessingMode processingMode,
        IServiceProvider serviceProvider)
    {
        var cacheService = serviceProvider.GetRequiredService<ICacheService>();
        var configuration = serviceProvider.GetRequiredService<IConfiguration>();

        return processingMode switch
        {
            // File-Preserving Modes: Use file rename coordination
            FileProcessingMode.LeaveUnchanged => CreateFileRenameCoordination(
                cacheService, configuration, serviceProvider, processingMode),
            
            FileProcessingMode.MarkAsProcessed => CreateFileRenameCoordination(
                cacheService, configuration, serviceProvider, processingMode),
            
            FileProcessingMode.CopyToBackup => CreateFileRenameCoordination(
                cacheService, configuration, serviceProvider, processingMode),
            
            FileProcessingMode.BackupAndMarkProcessed => CreateFileRenameCoordination(
                cacheService, configuration, serviceProvider, processingMode),

            // File-Consuming Modes: Use cache-only coordination
            FileProcessingMode.Delete => CreateCacheOnlyCoordination(
                cacheService, configuration, serviceProvider, processingMode),
            
            FileProcessingMode.BackupAndDelete => CreateCacheOnlyCoordination(
                cacheService, configuration, serviceProvider, processingMode),

            // File-Relocating Modes: Use destination tracking coordination
            FileProcessingMode.MoveToBackup => CreateDestinationTrackingCoordination(
                cacheService, configuration, serviceProvider, processingMode),

            // Default fallback to file rename coordination
            _ => CreateFileRenameCoordination(
                cacheService, configuration, serviceProvider, processingMode)
        };
    }

    /// <summary>
    /// Gets a description of which coordination strategy will be used for a processing mode
    /// </summary>
    /// <param name="processingMode">The file processing mode</param>
    /// <returns>Human-readable description of the coordination strategy</returns>
    public static string GetCoordinationStrategyDescription(FileProcessingMode processingMode)
    {
        return processingMode switch
        {
            FileProcessingMode.LeaveUnchanged => "File-rename coordination (pod extensions)",
            FileProcessingMode.MarkAsProcessed => "File-rename coordination (pod extensions)",
            FileProcessingMode.CopyToBackup => "File-rename coordination (pod extensions)",
            FileProcessingMode.BackupAndMarkProcessed => "File-rename coordination (pod extensions)",
            
            FileProcessingMode.Delete => "Cache-only coordination (no file operations)",
            FileProcessingMode.BackupAndDelete => "Cache-only coordination (no file operations)",
            
            FileProcessingMode.MoveToBackup => "Destination-tracking coordination (track moves)",
            
            _ => "File-rename coordination (default)"
        };
    }

    /// <summary>
    /// Gets the coordination strategy type for a processing mode
    /// </summary>
    /// <param name="processingMode">The file processing mode</param>
    /// <returns>Coordination strategy type</returns>
    public static CoordinationStrategyType GetCoordinationStrategyType(FileProcessingMode processingMode)
    {
        return processingMode switch
        {
            FileProcessingMode.LeaveUnchanged => CoordinationStrategyType.FileRename,
            FileProcessingMode.MarkAsProcessed => CoordinationStrategyType.FileRename,
            FileProcessingMode.CopyToBackup => CoordinationStrategyType.FileRename,
            FileProcessingMode.BackupAndMarkProcessed => CoordinationStrategyType.FileRename,
            
            FileProcessingMode.Delete => CoordinationStrategyType.CacheOnly,
            FileProcessingMode.BackupAndDelete => CoordinationStrategyType.CacheOnly,
            
            FileProcessingMode.MoveToBackup => CoordinationStrategyType.DestinationTracking,
            
            _ => CoordinationStrategyType.FileRename
        };
    }

    private static IProcessingModeCoordination CreateFileRenameCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        IServiceProvider serviceProvider,
        FileProcessingMode processingMode)
    {
        var logger = serviceProvider.GetRequiredService<ILogger<FileRenameCoordination>>();
        return new FileRenameCoordination(cacheService, configuration, logger, processingMode);
    }

    private static IProcessingModeCoordination CreateCacheOnlyCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        IServiceProvider serviceProvider,
        FileProcessingMode processingMode)
    {
        var logger = serviceProvider.GetRequiredService<ILogger<CacheOnlyCoordination>>();
        return new CacheOnlyCoordination(cacheService, configuration, logger, processingMode);
    }

    private static IProcessingModeCoordination CreateDestinationTrackingCoordination(
        ICacheService cacheService,
        IConfiguration configuration,
        IServiceProvider serviceProvider,
        FileProcessingMode processingMode)
    {
        var logger = serviceProvider.GetRequiredService<ILogger<DestinationTrackingCoordination>>();
        return new DestinationTrackingCoordination(cacheService, configuration, logger, processingMode);
    }
}

/// <summary>
/// Enumeration of coordination strategy types
/// </summary>
public enum CoordinationStrategyType
{
    /// <summary>
    /// File rename coordination with pod extensions
    /// </summary>
    FileRename,

    /// <summary>
    /// Cache-only coordination without file operations
    /// </summary>
    CacheOnly,

    /// <summary>
    /// Destination tracking coordination for moved files
    /// </summary>
    DestinationTracking
}

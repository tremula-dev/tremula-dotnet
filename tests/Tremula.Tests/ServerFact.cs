using Xunit;

namespace Tremula.Tests;

/// <summary>A test that needs the server, and is reported as skipped without it.</summary>
internal sealed class ServerFactAttribute : FactAttribute
{
    public ServerFactAttribute() => Skip = TestServerHelper.SkipReason;
}

/// <inheritdoc cref="ServerFactAttribute"/>
internal sealed class ServerTheoryAttribute : TheoryAttribute
{
    public ServerTheoryAttribute() => Skip = TestServerHelper.SkipReason;
}

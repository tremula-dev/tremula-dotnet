using Xunit;

namespace Tremula.Tests;

public sealed class ShardRouterTests
{
    [Theory]
    [InlineData("counter", 99, "counter")]
    [InlineData("users.42.name", 51, "users")]
    [InlineData("sessions.s1.user", 140, "sessions.s1")]
    [InlineData("sessions.s2", 165, "sessions.s2")]
    public void OfficialSlotRoutingTestVectors(string path, int expectedSlot, string expectedOwnerKey)
    {
        var router = new ShardRouter(
            slotCount: 256,
            defaultDepth: 1,
            rules: new Dictionary<string, int> { ["sessions"] = 2 });

        var result = router.Route(path);
        Assert.True(result.IsSingleShard);
        Assert.Equal(expectedSlot, result.Slot);
        Assert.Equal(expectedOwnerKey, result.OwnerKey);
    }

    [Fact]
    public void HandlesExpressionsScatterAndLongestPrefix()
    {
        var router = new ShardRouter(
            slotCount: 256,
            defaultDepth: 1,
            rules: new Dictionary<string, int>
            {
                ["sessions"] = 2,
                ["sessions.vip"] = 3,
            });

        // Expression after leading keys still routes cleanly
        Assert.Equal(140, router.SlotForPath("sessions.s1.cart[?(@.qty > 1)].sku"));
        Assert.Equal(140, router.SlotForPath("sessions.s1..items"));

        // Insufficient leading keys scatter
        Assert.False(router.Route(".").IsSingleShard);
        Assert.False(router.Route("").IsSingleShard);
        Assert.False(router.Route("sessions").IsSingleShard);
        Assert.False(router.Route("sessions.vip").IsSingleShard);
        Assert.False(router.Route("*").IsSingleShard);
        Assert.False(router.Route("[0]").IsSingleShard);

        // Longest prefix wins (sessions.vip requires depth 3)
        var vip = router.Route("sessions.vip.u99.profile");
        Assert.True(vip.IsSingleShard);
        Assert.Equal("sessions.vip.u99", vip.OwnerKey);

        // Rule removal restores parent rule
        Assert.True(router.RemoveDepth("sessions.vip"));
        var afterRemove = router.Route("sessions.vip.u99");
        Assert.Equal("sessions.vip", afterRemove.OwnerKey);
    }
}

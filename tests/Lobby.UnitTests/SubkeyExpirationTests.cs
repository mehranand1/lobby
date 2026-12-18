using Lobby.Server;

namespace Lobby.UnitTests;

public sealed class SubkeyExpirationTests
{
    [Fact]
    public void ReadsBatchedFieldsUsingByteLengths()
    {
        Assert.True(SubkeyExpiration.TryParse("3:l|1|5:u,é|,1:z"u8, out var message));
        Assert.Equal("l|1", message!.Key);
        Assert.Equal(["u,é|", "z"], message.Fields);
    }

    [Theory]
    [InlineData("")]
    [InlineData("3:ab")]
    [InlineData("1:k,1:u")]
    [InlineData("1:k|")]
    [InlineData("1:k|-1:a")]
    [InlineData("1:k|2:a")]
    [InlineData("1:k|1:a,")]
    [InlineData("1:k|1:a;1:b")]
    [InlineData("1:k|9999999999999999999:a")]
    public void RejectsMalformedEntries(string message)
    {
        Assert.False(SubkeyExpiration.TryParse(System.Text.Encoding.UTF8.GetBytes(message), out var parsed));
        Assert.Null(parsed);
    }
}

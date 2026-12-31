namespace Tremula.Tests;

/// <summary>An empty list that does something when it is encoded.</summary>
internal sealed class HookedCollection(Action hook) : System.Collections.ICollection
{
    public bool IsEncoded { get; private set; }

    public int Count
    {
        get
        {
            IsEncoded = true;
            hook();
            return 0;
        }
    }

    public bool IsSynchronized => false;
    public object SyncRoot => this;
    public void CopyTo(Array array, int index) { }
    public System.Collections.IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
}

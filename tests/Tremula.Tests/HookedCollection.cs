namespace Tremula.Tests;

/// <summary>An empty list that does something when it is encoded for the first time.</summary>
internal sealed class HookedCollection(Action hook) : System.Collections.ICollection
{
    private int _isEncoded;

    public bool IsEncoded => _isEncoded != 0;

    public int Count
    {
        get
        {
            if (Interlocked.Exchange(ref _isEncoded, 1) == 0) hook();
            return 0;
        }
    }

    public bool IsSynchronized => false;
    public object SyncRoot => this;
    public void CopyTo(Array array, int index) { }
    public System.Collections.IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
}

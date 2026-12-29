using System;
using System.Collections;
using System.Collections.Generic;

namespace PgBolt.Generators
{
    /// <summary>Array with structural equality for incremental generator caching.</summary>
    internal readonly struct EquatableArray<T> : IEquatable<EquatableArray<T>>, IEnumerable<T> where T : IEquatable<T>
    {
        private readonly T[]? _items;

        public EquatableArray(T[] items) => _items = items;

        public int Count => _items?.Length ?? 0;

        public T this[int index] => (_items ?? Array.Empty<T>())[index];

        public int BinarySearch(T value, IComparer<T> comparer)
        {
            if (_items is null || _items.Length == 0)
            {
                return -1;
            }
            return Array.BinarySearch(_items, value, comparer);
        }

        public bool Equals(EquatableArray<T> other)
        {
            if (ReferenceEquals(_items, other._items))
            {
                return true;
            }
            var a = _items;
            var b = other._items;
            var lengthA = a?.Length ?? 0;
            var lengthB = b?.Length ?? 0;
            if (lengthA != lengthB)
            {
                return false;
            }
            for (var i = 0; i < lengthA; i++)
            {
                if (!a![i].Equals(b![i]))
                {
                    return false;
                }
            }
            return true;
        }

        public override bool Equals(object? obj) => obj is EquatableArray<T> other && Equals(other);

        public override int GetHashCode()
        {
            if (_items is null || _items.Length == 0)
            {
                return 0;
            }
            unchecked
            {
                var hash = 17;
                var items = _items;
                for (var i = 0; i < items.Length; i++)
                {
                    hash = hash * 31 + (items[i]?.GetHashCode() ?? 0);
                }
                return hash;
            }
        }

        public Enumerator GetEnumerator() => new(_items);

        IEnumerator<T> IEnumerable<T>.GetEnumerator() =>
            ((IEnumerable<T>)(_items ?? Array.Empty<T>())).GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => ((IEnumerable<T>)this).GetEnumerator();

        internal struct Enumerator
        {
            private readonly T[] _items;
            private int _index;

            internal Enumerator(T[]? items)
            {
                _items = items ?? Array.Empty<T>();
                _index = -1;
            }

            public T Current => _items[_index];

            public bool MoveNext()
            {
                var next = _index + 1;
                if (next < _items.Length)
                {
                    _index = next;
                    return true;
                }
                return false;
            }
        }
    }
}

using System.Buffers.Binary;

namespace Emporion.Protos;

/// <summary>
///     Minimal protobuf writer for flat messages, the counterpart of <see cref="WireReader" />. Like
///     proto3 it leaves out fields that have their default value.
/// </summary>
internal ref struct WireWriter(Span<byte> target)
{
    private readonly Span<byte> _target = target;

    public int Length { get; private set; }

    public void WriteInt64(int field, long value)
    {
        if (value == 0) return;

        WriteVarint(((uint)field << 3) | WireReader.Varint);
        WriteVarint((ulong)value);
    }

    public void WriteFixed64(int field, long value)
    {
        if (value == 0) return;

        WriteVarint(((uint)field << 3) | WireReader.Fixed64);
        BinaryPrimitives.WriteInt64LittleEndian(_target[Length..], value);
        Length += sizeof(long);
    }

    public void WriteBytes(int field, ReadOnlySpan<byte> value)
    {
        if (value.IsEmpty) return;

        WriteVarint(((uint)field << 3) | WireReader.LengthDelimited);
        WriteVarint((uint)value.Length);
        value.CopyTo(_target[Length..]);
        Length += value.Length;
    }

    private void WriteVarint(ulong value)
    {
        var length = Length;
        while (value >= 0x80)
        {
            _target[length++] = (byte)(value | 0x80);
            value >>= 7;
        }

        _target[length++] = (byte)value;
        Length = length;
    }
}
